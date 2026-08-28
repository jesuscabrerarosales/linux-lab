import json
import time
import uuid
import itertools
import threading

from locust import HttpUser, task, between, events

DEPARTAMENTOS = [
    "Amazonas", "Áncash", "Apurímac", "Arequipa", "Ayacucho",
    "Cajamarca", "Callao", "Cusco", "Huancavelica", "Huánuco",
    "Ica", "Junín", "La Libertad", "Lambayeque", "Lima Metropolitana",
    "Región Lima", "Loreto", "Madre de Dios", "Moquegua", "Pasco",
    "Piura", "Puno", "San Martín", "Tacna", "Tumbes", "Ucayali",
]

_ciclo = itertools.cycle(DEPARTAMENTOS)
_lock = threading.Lock()

def siguiente_departamento():
    with _lock:
        return next(_ciclo)


class ChatSseUser(HttpUser):
    wait_time = between(2, 5)

    def on_start(self):
        self.session_id = str(uuid.uuid4())
        self.departamento = siguiente_departamento()

    @task
    def stream_pregunta(self):
        payload = {
            "sessionId": self.session_id,
            "pregunta": f"¿Cuánta es la población total en el departamento de {self.departamento}?",
            "codigoCcdd": None,
            "codigoCcpp": None,
            "codigoCcdi": None,
            "idIndicador": None,
        }
        headers = {
            "Content-Type": "application/json",
            "Accept": "text/event-stream",
            "X-Session-Id": self.session_id,
        }

        start_time = time.time()
        first_token_time = None
        buffer = ""
        end_reason = "end"

        try:
            with self.client.post(
                    "/api/v1/chat/stream",
                    json=payload,
                    headers=headers,
                    stream=True,
                    catch_response=True,
                    name="/api/v1/chat/stream",
            ) as response:

                if response.status_code == 429:
                    response.failure("Rate limit (429)")
                    return
                if response.status_code != 200:
                    response.failure(f"HTTP {response.status_code}")
                    return

                for chunk in response.iter_content(chunk_size=None, decode_unicode=True):
                    if not chunk:
                        continue
                    buffer += chunk
                    events_raw = buffer.split("\n\n")
                    buffer = events_raw.pop()

                    for ev in events_raw:
                        for line in ev.split("\n"):
                            if not line.startswith("data:"):
                                continue
                            data_str = line[5:].strip()
                            if not data_str:
                                continue
                            try:
                                data = json.loads(data_str)
                            except json.JSONDecodeError:
                                continue

                            if first_token_time is None:
                                first_token_time = time.time()
                                events.request.fire(
                                    request_type="SSE",
                                    name="/chat/stream [first_token]",
                                    response_time=(first_token_time - start_time) * 1000,
                                    response_length=len(data_str),
                                    exception=None,
                                )

                            tipo = data.get("tipo")
                            if tipo == "error":
                                end_reason = "error"
                            if tipo in ("end", "error"):
                                total_time = (time.time() - start_time) * 1000
                                if end_reason == "error":
                                    response.failure(f"tipo=error: {data.get('token')}")
                                else:
                                    response.success()
                                events.request.fire(
                                    request_type="SSE",
                                    name="/chat/stream [total]",
                                    response_time=total_time,
                                    response_length=0,
                                    exception=None,
                                )
                                return

                response.failure("Stream cerrado sin evento end")

        except Exception as e:
            events.request.fire(
                request_type="SSE",
                name="/chat/stream [exception]",
                response_time=(time.time() - start_time) * 1000,
                response_length=0,
                exception=e,
            )
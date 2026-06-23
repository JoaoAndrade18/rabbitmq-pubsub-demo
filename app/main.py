"""
Camada web da demo (FastAPI).

- Serve o dashboard (app/static/index.html).
- Expõe uma API REST para controlar publishers e subscribers.
- Mantém um WebSocket (/ws) por onde TODOS os eventos do RabbitMQ são
  empurrados para o navegador em tempo real.

A ponte entre as threads do pika (mundo síncrono) e o asyncio do FastAPI é
feita por uma fila thread-safe (manager.events): uma task assíncrona fica
drenando essa fila e retransmitindo cada evento para os navegadores conectados.
"""
from __future__ import annotations

import asyncio
import json
import os
from contextlib import asynccontextmanager

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from manager import (
    BrokerConfig,
    Manager,
    PublisherConfig,
    SubscriberConfig,
)

STATIC_DIR = os.path.join(os.path.dirname(__file__), "static")

manager = Manager()


# --------------------------------------------------------------------------- #
# Gerência de conexões WebSocket
# --------------------------------------------------------------------------- #
class Hub:
    def __init__(self) -> None:
        self.clients: set[WebSocket] = set()

    async def connect(self, ws: WebSocket) -> None:
        await ws.accept()
        self.clients.add(ws)

    def disconnect(self, ws: WebSocket) -> None:
        self.clients.discard(ws)

    async def broadcast(self, message: dict) -> None:
        dead = []
        data = json.dumps(message, default=str)
        for ws in list(self.clients):
            try:
                await ws.send_text(data)
            except Exception:
                dead.append(ws)
        for ws in dead:
            self.disconnect(ws)


hub = Hub()


# --------------------------------------------------------------------------- #
# Tasks de fundo: drena eventos do manager e dispara estatísticas
# --------------------------------------------------------------------------- #
async def event_pump() -> None:
    loop = asyncio.get_running_loop()
    while True:
        # manager.events é uma queue.Queue (bloqueante). Rodamos o .get() num
        # executor pra não travar o event loop do asyncio.
        ev = await loop.run_in_executor(None, manager.events.get)
        await hub.broadcast(ev)


async def stats_loop() -> None:
    while True:
        await asyncio.sleep(1.0)
        await hub.broadcast(manager.snapshot())


@asynccontextmanager
async def lifespan(app: FastAPI):
    tasks = [asyncio.create_task(event_pump()),
             asyncio.create_task(stats_loop())]
    manager.check_broker()
    yield
    manager.stop_all()
    for t in tasks:
        t.cancel()


app = FastAPI(title="Demo RabbitMQ Pub/Sub", lifespan=lifespan)


# --------------------------------------------------------------------------- #
# Modelos de request (o que o navegador envia)
# --------------------------------------------------------------------------- #
def split_lines(s: str | None) -> list[str]:
    """Quebra texto em itens por vírgula ou quebra de linha, sem vazios."""
    if not s:
        return []
    raw = s.replace(",", "\n").splitlines()
    return [x.strip() for x in raw if x.strip()]


def parse_json_obj(s: str | None) -> dict:
    if not s or not s.strip():
        return {}
    try:
        val = json.loads(s)
        return val if isinstance(val, dict) else {}
    except json.JSONDecodeError:
        return {}


class BrokerReq(BaseModel):
    host: str = "localhost"
    port: int = 5672
    user: str = "demo"
    password: str = "demo"
    vhost: str = "/"


class PublisherReq(BaseModel):
    label: str = "Publisher"
    exchange: str = "demo.topic"
    exchange_type: str = "topic"
    durable_exchange: bool = False
    routing_keys: str = "pedido.criado"
    rk_mode: str = "sequence"
    body_template: str = "Mensagem #{seq} @ {ts}"
    padding_bytes: int = 0
    persistent: bool = False
    headers: str = ""
    rate: float = 2.0
    count: int = 0


class SubscriberReq(BaseModel):
    label: str = "Subscriber"
    exchange: str = "demo.topic"
    exchange_type: str = "topic"
    durable_exchange: bool = False
    queue_name: str = ""
    durable_queue: bool = False
    exclusive: bool = False
    auto_delete: bool = True
    binding_keys: str = "pedido.*"
    binding_headers: str = ""
    x_match: str = "all"
    prefetch: int = 0
    auto_ack: bool = False
    process_ms: int = 0
    nack_prob: float = 0.0
    requeue: bool = True


# --------------------------------------------------------------------------- #
# Endpoints REST
# --------------------------------------------------------------------------- #
@app.get("/")
async def index():
    return FileResponse(os.path.join(STATIC_DIR, "index.html"))


@app.get("/api/state")
async def state():
    return manager.snapshot()


@app.post("/api/broker")
async def set_broker(req: BrokerReq):
    manager.set_broker(host=req.host, port=req.port, user=req.user,
                       password=req.password, vhost=req.vhost)
    return manager.check_broker()


@app.get("/api/broker/check")
async def check_broker():
    return manager.check_broker()


@app.post("/api/publisher")
async def start_publisher(req: PublisherReq):
    cfg = PublisherConfig(
        label=req.label,
        exchange=req.exchange,
        exchange_type=req.exchange_type,
        durable_exchange=req.durable_exchange,
        routing_keys=split_lines(req.routing_keys) or [""],
        rk_mode=req.rk_mode,
        body_template=req.body_template,
        padding_bytes=req.padding_bytes,
        persistent=req.persistent,
        headers=parse_json_obj(req.headers),
        rate=req.rate,
        count=req.count,
    )
    pid = manager.start_publisher(cfg)
    return {"id": pid}


@app.delete("/api/publisher/{pid}")
async def stop_publisher(pid: str):
    manager.stop_publisher(pid)
    return {"ok": True}


@app.post("/api/subscriber")
async def add_subscriber(req: SubscriberReq):
    cfg = SubscriberConfig(
        label=req.label,
        exchange=req.exchange,
        exchange_type=req.exchange_type,
        durable_exchange=req.durable_exchange,
        queue_name=req.queue_name,
        durable_queue=req.durable_queue,
        exclusive=req.exclusive,
        auto_delete=req.auto_delete,
        binding_keys=split_lines(req.binding_keys),
        binding_headers=parse_json_obj(req.binding_headers),
        x_match=req.x_match,
        prefetch=req.prefetch,
        auto_ack=req.auto_ack,
        process_ms=req.process_ms,
        nack_prob=req.nack_prob,
        requeue=req.requeue,
    )
    sid = manager.add_subscriber(cfg)
    return {"id": sid}


@app.delete("/api/subscriber/{sid}")
async def remove_subscriber(sid: str):
    manager.remove_subscriber(sid)
    return {"ok": True}


@app.post("/api/stop_all")
async def stop_all():
    manager.stop_all()
    return {"ok": True}


# --------------------------------------------------------------------------- #
# WebSocket
# --------------------------------------------------------------------------- #
@app.websocket("/ws")
async def ws_endpoint(ws: WebSocket):
    await hub.connect(ws)
    # manda o estado atual assim que o cliente conecta
    await ws.send_text(json.dumps(manager.snapshot(), default=str))
    try:
        while True:
            # não esperamos comandos via WS; só mantemos a conexão viva
            await ws.receive_text()
    except WebSocketDisconnect:
        hub.disconnect(ws)
    except Exception:
        hub.disconnect(ws)


app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")

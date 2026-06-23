"""
Núcleo da demo de RabbitMQ.

Cada *publisher* e cada *subscriber* roda em sua PRÓPRIA thread, com sua PRÓPRIA
conexão pika (BlockingConnection). Isso é proposital e segue a boa prática do
RabbitMQ: uma conexão (ou ao menos um canal) não deve ser compartilhada entre
threads. Assim, N subscribers rodam de verdade em paralelo, como se fossem N
processos/terminais diferentes.

Todos os eventos interessantes (mensagem publicada, mensagem recebida, erros...)
são empurrados para uma fila thread-safe `events`, que a camada web (main.py)
consome e reenvia para o navegador via WebSocket, em tempo real.
"""
from __future__ import annotations

import itertools
import json
import queue
import random
import threading
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

import pika
import pika.exceptions


# --------------------------------------------------------------------------- #
# Configuração de conexão com o broker
# --------------------------------------------------------------------------- #
@dataclass
class BrokerConfig:
    host: str = "localhost"
    port: int = 5672
    user: str = "demo"
    password: str = "demo"
    vhost: str = "/"

    def params(self) -> pika.ConnectionParameters:
        return pika.ConnectionParameters(
            host=self.host,
            port=self.port,
            virtual_host=self.vhost,
            credentials=pika.PlainCredentials(self.user, self.password),
            heartbeat=30,
            blocked_connection_timeout=30,
            connection_attempts=1,
        )


def now_iso() -> str:
    return datetime.now().strftime("%H:%M:%S.%f")[:-3]


def fmt_err(e: Exception) -> str:
    """Mensagem legível: erros de conexão do pika costumam ter str() vazia."""
    msg = str(e).strip()
    if msg:
        return msg
    if isinstance(e, pika.exceptions.AMQPConnectionError):
        return "não foi possível conectar ao broker (RabbitMQ está rodando?)"
    return type(e).__name__


# --------------------------------------------------------------------------- #
# Publisher
# --------------------------------------------------------------------------- #
@dataclass
class PublisherConfig:
    exchange: str = "demo.topic"
    exchange_type: str = "topic"          # fanout | direct | topic | headers
    durable_exchange: bool = False
    routing_keys: list[str] = field(default_factory=lambda: ["pedido.criado"])
    rk_mode: str = "sequence"             # sequence | random
    body_template: str = "Mensagem #{seq} @ {ts}"
    padding_bytes: int = 0                # enche o payload p/ demonstrar tamanho
    persistent: bool = False              # delivery_mode=2 (mensagem persistente)
    headers: dict[str, Any] = field(default_factory=dict)  # p/ exchange headers
    rate: float = 2.0                     # mensagens por segundo
    count: int = 0                        # 0 = infinito; >0 = envia N e para
    label: str = "Publisher"


class Publisher(threading.Thread):
    def __init__(self, pid: str, broker: BrokerConfig, cfg: PublisherConfig,
                 emit, on_done):
        super().__init__(daemon=True, name=f"pub-{pid}")
        self.id = pid
        self.broker = broker
        self.cfg = cfg
        self.emit = emit
        self.on_done = on_done
        self._running = threading.Event()
        self._running.set()
        self.sent = 0

    def stop(self) -> None:
        self._running.clear()

    def _build_body(self, seq: int) -> str:
        body = self.cfg.body_template.format(
            seq=seq,
            ts=now_iso(),
            rand=random.randint(0, 9999),
            uuid=uuid.uuid4().hex[:8],
        )
        if self.cfg.padding_bytes > 0:
            faltam = self.cfg.padding_bytes - len(body.encode())
            if faltam > 0:
                body += " " + ("." * faltam)
        return body

    def run(self) -> None:
        try:
            conn = pika.BlockingConnection(self.broker.params())
            ch = conn.channel()
            # Confirmações do broker: garante que sabemos se a mensagem foi aceita.
            ch.confirm_delivery()
            if self.cfg.exchange:  # exchange "" é a default (não se declara)
                ch.exchange_declare(
                    exchange=self.cfg.exchange,
                    exchange_type=self.cfg.exchange_type,
                    durable=self.cfg.durable_exchange,
                )
        except pika.exceptions.AMQPError as e:
            self.emit({"type": "log", "level": "error", "scope": "pub",
                       "id": self.id, "msg": f"Falha ao abrir publisher: {fmt_err(e)}"})
            self.on_done(self.id)
            return

        self.emit({"type": "publisher_started", "id": self.id,
                   "config": describe_pub(self.cfg)})

        rk_cycle = itertools.cycle(self.cfg.routing_keys or [""])
        delay = 1.0 / self.cfg.rate if self.cfg.rate > 0 else 0.0
        props = pika.BasicProperties(
            content_type="text/plain",
            delivery_mode=2 if self.cfg.persistent else 1,
            headers=self.cfg.headers or None,
        )

        while self._running.is_set():
            if self.cfg.rk_mode == "random" and self.cfg.routing_keys:
                rk = random.choice(self.cfg.routing_keys)
            else:
                rk = next(rk_cycle)
            body = self._build_body(self.sent + 1)
            try:
                ch.basic_publish(
                    exchange=self.cfg.exchange,
                    routing_key=rk,
                    body=body.encode(),
                    properties=props,
                    mandatory=False,
                )
                self.sent += 1
                self.emit({
                    "type": "published", "id": self.id, "seq": self.sent,
                    "exchange": self.cfg.exchange, "routing_key": rk,
                    "size": len(body.encode()), "persistent": self.cfg.persistent,
                    "preview": body[:120], "ts": now_iso(),
                })
            except pika.exceptions.AMQPError as e:
                self.emit({"type": "log", "level": "error", "scope": "pub",
                           "id": self.id, "msg": f"Erro ao publicar: {fmt_err(e)}"})
                break

            if self.cfg.count and self.sent >= self.cfg.count:
                break
            if delay:
                # dorme em fatias pequenas p/ responder rápido ao stop
                slept = 0.0
                while slept < delay and self._running.is_set():
                    step = min(0.05, delay - slept)
                    time.sleep(step)
                    slept += step

        try:
            conn.close()
        except Exception:
            pass
        self.emit({"type": "publisher_stopped", "id": self.id, "sent": self.sent})
        self.on_done(self.id)


# --------------------------------------------------------------------------- #
# Subscriber
# --------------------------------------------------------------------------- #
@dataclass
class SubscriberConfig:
    exchange: str = "demo.topic"
    exchange_type: str = "topic"
    durable_exchange: bool = False
    queue_name: str = ""                  # "" => fila exclusiva gerada pelo broker
    durable_queue: bool = False
    exclusive: bool = False
    auto_delete: bool = True
    binding_keys: list[str] = field(default_factory=lambda: ["pedido.*"])
    binding_headers: dict[str, Any] = field(default_factory=dict)
    x_match: str = "all"                  # all | any  (exchange headers)
    prefetch: int = 0                     # 0 = sem limite (QoS / fair dispatch)
    auto_ack: bool = False
    process_ms: int = 0                   # simula tempo de processamento
    nack_prob: float = 0.0                # prob. de dar nack (simular falha)
    requeue: bool = True                  # nack recoloca na fila?
    label: str = "Subscriber"


class Subscriber(threading.Thread):
    def __init__(self, sid: str, broker: BrokerConfig, cfg: SubscriberConfig,
                 emit, on_done):
        super().__init__(daemon=True, name=f"sub-{sid}")
        self.id = sid
        self.broker = broker
        self.cfg = cfg
        self.emit = emit
        self.on_done = on_done
        self._running = threading.Event()
        self._running.set()
        self.received = 0
        self.acked = 0
        self.nacked = 0
        self.queue_real = cfg.queue_name

    def stop(self) -> None:
        self._running.clear()

    def _on_message(self, ch, method, properties, body):
        self.received += 1
        text = body.decode(errors="replace")

        # Decide a ação ANTES de simular o trabalho (pra mostrar no feed).
        if self.cfg.auto_ack:
            action = "auto-ack"
        elif self.cfg.nack_prob > 0 and random.random() < self.cfg.nack_prob:
            action = "nack-requeue" if self.cfg.requeue else "reject"
        else:
            action = "ack"

        self.emit({
            "type": "received", "id": self.id,
            "exchange": method.exchange or "(default)",
            "routing_key": method.routing_key,
            "redelivered": method.redelivered,
            "size": len(body), "body": text[:200], "action": action,
            "ts": now_iso(),
        })

        # Simula processamento (segura a mensagem; ótimo p/ mostrar prefetch).
        if self.cfg.process_ms > 0:
            slept = 0.0
            total = self.cfg.process_ms / 1000.0
            while slept < total and self._running.is_set():
                step = min(0.05, total - slept)
                time.sleep(step)
                slept += step

        if self.cfg.auto_ack:
            return  # broker já considerou entregue
        if action == "ack":
            ch.basic_ack(delivery_tag=method.delivery_tag)
            self.acked += 1
        else:
            ch.basic_nack(delivery_tag=method.delivery_tag,
                          requeue=self.cfg.requeue)
            self.nacked += 1

    def run(self) -> None:
        try:
            conn = pika.BlockingConnection(self.broker.params())
            ch = conn.channel()
            if self.cfg.exchange:
                ch.exchange_declare(
                    exchange=self.cfg.exchange,
                    exchange_type=self.cfg.exchange_type,
                    durable=self.cfg.durable_exchange,
                )
            result = ch.queue_declare(
                queue=self.cfg.queue_name,
                durable=self.cfg.durable_queue,
                exclusive=self.cfg.exclusive,
                auto_delete=self.cfg.auto_delete,
            )
            self.queue_real = result.method.queue

            # Bindings: como ligar a fila à exchange depende do tipo.
            if self.cfg.exchange:
                if self.cfg.exchange_type == "fanout":
                    ch.queue_bind(self.queue_real, self.cfg.exchange)
                elif self.cfg.exchange_type == "headers":
                    args = {"x-match": self.cfg.x_match,
                            **self.cfg.binding_headers}
                    ch.queue_bind(self.queue_real, self.cfg.exchange,
                                  arguments=args)
                else:  # direct / topic
                    for bk in (self.cfg.binding_keys or [""]):
                        ch.queue_bind(self.queue_real, self.cfg.exchange,
                                      routing_key=bk)

            if self.cfg.prefetch > 0:
                ch.basic_qos(prefetch_count=self.cfg.prefetch)

            ch.basic_consume(self.queue_real, self._on_message,
                             auto_ack=self.cfg.auto_ack)
        except pika.exceptions.AMQPError as e:
            self.emit({"type": "log", "level": "error", "scope": "sub",
                       "id": self.id, "msg": f"Falha ao abrir subscriber: {fmt_err(e)}"})
            self.on_done(self.id)
            return

        self.emit({"type": "subscriber_added", "id": self.id,
                   "queue": self.queue_real, "config": describe_sub(self.cfg)})

        # Loop de consumo controlável: process_data_events processa callbacks
        # pendentes e devolve o controle a cada 0,5s pra checarmos o stop.
        try:
            while self._running.is_set():
                conn.process_data_events(time_limit=0.5)
        except pika.exceptions.AMQPError as e:
            self.emit({"type": "log", "level": "error", "scope": "sub",
                       "id": self.id, "msg": f"Conexão caiu: {fmt_err(e)}"})
        finally:
            try:
                conn.close()
            except Exception:
                pass
        self.emit({"type": "subscriber_removed", "id": self.id})
        self.on_done(self.id)


# --------------------------------------------------------------------------- #
# Descrições (resumo de config p/ a UI)
# --------------------------------------------------------------------------- #
def describe_pub(c: PublisherConfig) -> dict:
    return {
        "label": c.label, "exchange": c.exchange, "exchange_type": c.exchange_type,
        "durable_exchange": c.durable_exchange, "routing_keys": c.routing_keys,
        "rk_mode": c.rk_mode, "rate": c.rate, "count": c.count,
        "persistent": c.persistent, "padding_bytes": c.padding_bytes,
        "headers": c.headers,
    }


def describe_sub(c: SubscriberConfig) -> dict:
    return {
        "label": c.label, "exchange": c.exchange, "exchange_type": c.exchange_type,
        "queue_name": c.queue_name, "durable_queue": c.durable_queue,
        "exclusive": c.exclusive, "auto_delete": c.auto_delete,
        "binding_keys": c.binding_keys, "binding_headers": c.binding_headers,
        "x_match": c.x_match, "prefetch": c.prefetch, "auto_ack": c.auto_ack,
        "process_ms": c.process_ms, "nack_prob": c.nack_prob, "requeue": c.requeue,
    }


# --------------------------------------------------------------------------- #
# Manager: orquestra tudo
# --------------------------------------------------------------------------- #
class Manager:
    def __init__(self, broker: BrokerConfig | None = None):
        self.broker = broker or BrokerConfig()
        self.events: queue.Queue[dict] = queue.Queue()
        self._lock = threading.Lock()
        self._publishers: dict[str, Publisher] = {}
        self._subscribers: dict[str, Subscriber] = {}
        self._counter = itertools.count(1)

    def emit(self, ev: dict) -> None:
        self.events.put(ev)

    def _new_id(self, prefix: str) -> str:
        return f"{prefix}{next(self._counter)}"

    # -- broker ------------------------------------------------------------- #
    def set_broker(self, **kw) -> None:
        self.broker = BrokerConfig(**kw)

    def check_broker(self) -> dict:
        try:
            conn = pika.BlockingConnection(self.broker.params())
            conn.close()
            ev = {"type": "broker", "connected": True,
                  "detail": f"{self.broker.host}:{self.broker.port}"}
        except Exception as e:
            ev = {"type": "broker", "connected": False, "detail": fmt_err(e)}
        self.emit(ev)
        return ev

    # -- publishers --------------------------------------------------------- #
    def start_publisher(self, cfg: PublisherConfig) -> str:
        pid = self._new_id("pub")
        pub = Publisher(pid, self.broker, cfg, self.emit, self._remove_pub)
        with self._lock:
            self._publishers[pid] = pub
        pub.start()
        return pid

    def stop_publisher(self, pid: str) -> None:
        with self._lock:
            pub = self._publishers.get(pid)
        if pub:
            pub.stop()

    def _remove_pub(self, pid: str) -> None:
        with self._lock:
            self._publishers.pop(pid, None)

    # -- subscribers -------------------------------------------------------- #
    def add_subscriber(self, cfg: SubscriberConfig) -> str:
        sid = self._new_id("sub")
        sub = Subscriber(sid, self.broker, cfg, self.emit, self._remove_sub)
        with self._lock:
            self._subscribers[sid] = sub
        sub.start()
        return sid

    def remove_subscriber(self, sid: str) -> None:
        with self._lock:
            sub = self._subscribers.get(sid)
        if sub:
            sub.stop()

    def _remove_sub(self, sid: str) -> None:
        with self._lock:
            self._subscribers.pop(sid, None)

    # -- estado / estatísticas --------------------------------------------- #
    def snapshot(self) -> dict:
        with self._lock:
            pubs = [{"id": p.id, "label": p.cfg.label, "sent": p.sent,
                     "rate": p.cfg.rate} for p in self._publishers.values()]
            subs = [{"id": s.id, "label": s.cfg.label, "queue": s.queue_real,
                     "received": s.received, "acked": s.acked,
                     "nacked": s.nacked} for s in self._subscribers.values()]
        return {"type": "stats", "publishers": pubs, "subscribers": subs,
                "ts": now_iso()}

    def stop_all(self) -> None:
        with self._lock:
            pubs = list(self._publishers.values())
            subs = list(self._subscribers.values())
        for p in pubs:
            p.stop()
        for s in subs:
            s.stop()

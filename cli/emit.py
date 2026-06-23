#!/usr/bin/env python3
"""
Publisher de linha de comando (para demonstrar em um terminal separado).

Exemplos:
  # Topic, alternando entre 3 routing keys, 2 msg/s, infinito:
  python cli/emit.py --exchange demo.topic --type topic \\
      --routing-key pedido.criado pedido.pago log.erro --rate 2

  # Fanout (broadcast) — a routing key é ignorada:
  python cli/emit.py --exchange logs.fanout --type fanout --rate 1

  # Work queue (exchange default, roteia pela fila 'tarefas'):
  python cli/emit.py --exchange "" --routing-key tarefas --rate 5 --count 20

Use junto com os subscribers (cli/receive.py) em outros terminais.
"""
import argparse
import itertools
import random
import time
from datetime import datetime

import pika


def main() -> None:
    ap = argparse.ArgumentParser(description="Publisher RabbitMQ (CLI)")
    ap.add_argument("--host", default="localhost")
    ap.add_argument("--port", type=int, default=5672)
    ap.add_argument("--user", default="demo")
    ap.add_argument("--password", default="demo")
    ap.add_argument("--exchange", default="demo.topic",
                    help='nome da exchange ("" = exchange default)')
    ap.add_argument("--type", default="topic",
                    choices=["fanout", "direct", "topic", "headers"])
    ap.add_argument("--durable", action="store_true", help="exchange durável")
    ap.add_argument("--routing-key", nargs="+", default=["pedido.criado"],
                    help="uma ou mais routing keys (alterna entre elas)")
    ap.add_argument("--random-key", action="store_true",
                    help="escolhe routing key aleatória a cada msg")
    ap.add_argument("--body", default="Mensagem #{seq} @ {ts}",
                    help="template: {seq} {ts} {rand}")
    ap.add_argument("--persistent", action="store_true",
                    help="delivery_mode=2 (mensagem persistente)")
    ap.add_argument("--rate", type=float, default=2.0, help="mensagens por segundo")
    ap.add_argument("--count", type=int, default=0, help="0 = infinito")
    args = ap.parse_args()

    params = pika.ConnectionParameters(
        host=args.host, port=args.port,
        credentials=pika.PlainCredentials(args.user, args.password),
        heartbeat=30)
    conn = pika.BlockingConnection(params)
    ch = conn.channel()
    if args.exchange:
        ch.exchange_declare(exchange=args.exchange, exchange_type=args.type,
                            durable=args.durable)

    props = pika.BasicProperties(
        content_type="text/plain",
        delivery_mode=2 if args.persistent else 1)

    print(f"[publisher] exchange='{args.exchange or '(default)'}' tipo={args.type} "
          f"rate={args.rate}/s keys={args.routing_key}  (Ctrl+C para parar)")

    rk_cycle = itertools.cycle(args.routing_key)
    delay = 1.0 / args.rate if args.rate > 0 else 0
    seq = 0
    try:
        while True:
            rk = random.choice(args.routing_key) if args.random_key else next(rk_cycle)
            seq += 1
            body = args.body.format(
                seq=seq, ts=datetime.now().strftime("%H:%M:%S"),
                rand=random.randint(0, 9999))
            ch.basic_publish(exchange=args.exchange, routing_key=rk,
                             body=body.encode(), properties=props)
            print(f"  → [{rk}] {body}")
            if args.count and seq >= args.count:
                break
            if delay:
                time.sleep(delay)
    except KeyboardInterrupt:
        print("\n[publisher] encerrado.")
    finally:
        conn.close()


if __name__ == "__main__":
    main()

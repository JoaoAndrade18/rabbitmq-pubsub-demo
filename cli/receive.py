#!/usr/bin/env python3
"""
Subscriber de linha de comando (rode em vários terminais para ver N consumidores).

Exemplos:
  # Topic: recebe tudo que casar com 'pedido.*'
  python cli/receive.py --exchange demo.topic --type topic --binding pedido.*

  # Fanout: cada terminal cria sua própria fila e recebe tudo (broadcast)
  python cli/receive.py --exchange logs.fanout --type fanout

  # Work queue: vários terminais na MESMA fila competem pelas mensagens.
  #   Abra 2-3 terminais com a linha abaixo e veja o round-robin:
  python cli/receive.py --exchange "" --queue tarefas --prefetch 1 --work-ms 800

Dica: '#' casa com qualquer coisa no topic; '*' casa exatamente uma palavra.
"""
import argparse
import time

import pika


def main() -> None:
    ap = argparse.ArgumentParser(description="Subscriber RabbitMQ (CLI)")
    ap.add_argument("--host", default="localhost")
    ap.add_argument("--port", type=int, default=5672)
    ap.add_argument("--user", default="demo")
    ap.add_argument("--password", default="demo")
    ap.add_argument("--exchange", default="demo.topic",
                    help='nome da exchange ("" = exchange default)')
    ap.add_argument("--type", default="topic",
                    choices=["fanout", "direct", "topic", "headers"])
    ap.add_argument("--queue", default="",
                    help="nome da fila (vazio = fila exclusiva temporária)")
    ap.add_argument("--durable", action="store_true", help="fila durável")
    ap.add_argument("--binding", nargs="*", default=["#"],
                    help="binding key(s) para direct/topic")
    ap.add_argument("--prefetch", type=int, default=0, help="QoS (0 = ilimitado)")
    ap.add_argument("--auto-ack", action="store_true")
    ap.add_argument("--work-ms", type=int, default=0,
                    help="simula tempo de processamento em ms")
    args = ap.parse_args()

    params = pika.ConnectionParameters(
        host=args.host, port=args.port,
        credentials=pika.PlainCredentials(args.user, args.password),
        heartbeat=30)
    conn = pika.BlockingConnection(params)
    ch = conn.channel()

    if args.exchange:
        ch.exchange_declare(exchange=args.exchange, exchange_type=args.type)

    # fila vazia => exclusiva e temporária (some quando o terminal fecha)
    excl = args.queue == ""
    result = ch.queue_declare(queue=args.queue, durable=args.durable,
                             exclusive=excl, auto_delete=excl)
    queue = result.method.queue

    if args.exchange:
        if args.type == "fanout":
            ch.queue_bind(queue, args.exchange)
        else:
            for bk in args.binding:
                ch.queue_bind(queue, args.exchange, routing_key=bk)

    if args.prefetch > 0:
        ch.basic_qos(prefetch_count=args.prefetch)

    print(f"[subscriber] fila='{queue}' exchange='{args.exchange or '(default)'}' "
          f"bind={args.binding}  (Ctrl+C para sair)")

    def callback(ch, method, properties, body):
        redeliv = " ↻REENTREGA" if method.redelivered else ""
        print(f"  ← [{method.routing_key}]{redeliv} {body.decode(errors='replace')}")
        if args.work_ms:
            time.sleep(args.work_ms / 1000.0)
        if not args.auto_ack:
            ch.basic_ack(delivery_tag=method.delivery_tag)

    ch.basic_consume(queue, callback, auto_ack=args.auto_ack)
    try:
        ch.start_consuming()
    except KeyboardInterrupt:
        print("\n[subscriber] encerrado.")
        ch.stop_consuming()
    finally:
        conn.close()


if __name__ == "__main__":
    main()

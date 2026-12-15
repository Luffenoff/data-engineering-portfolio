"""Читатель telemetry.

Одинаковый --group делит партиции. Другой --group читает топик со своей позиции.
Битый JSON логируется и пропускается, offset коммитится.
"""

import argparse
import json

from kafka import KafkaConsumer
from kafka.consumer.subscription_state import ConsumerRebalanceListener

BOOTSTRAP = "localhost:9092"
TOPIC = "telemetry"


class PrintAssign(ConsumerRebalanceListener):
    def __init__(self, name):
        self.name = name

    def on_partitions_revoked(self, revoked):
        parts = sorted(tp.partition for tp in revoked)
        print(f"[{self.name}] отозваны партиции: {parts}", flush=True)

    def on_partitions_assigned(self, assigned):
        parts = sorted(tp.partition for tp in assigned)
        print(f"[{self.name}] назначены партиции: {parts}", flush=True)


def parse_event(value):
    if not isinstance(value, (bytes, bytearray)):
        raise json.JSONDecodeError("пустой payload", "", 0)
    return json.loads(value.decode("utf-8"))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--group", required=True, help="consumer group id")
    parser.add_argument("--name", default="consumer", help="имя в логе")
    parser.add_argument(
        "--idle-ms",
        type=int,
        default=None,
        help="выйти, если столько миллисекунд нет новых сообщений",
    )
    args = parser.parse_args()

    config = dict(
        bootstrap_servers=BOOTSTRAP,
        group_id=args.group,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
    )
    if args.idle_ms is not None:
        config["consumer_timeout_ms"] = args.idle_ms

    consumer = KafkaConsumer(**config)
    consumer.subscribe([TOPIC], listener=PrintAssign(args.name))
    print(f"[{args.name}] группа {args.group}, читаем {TOPIC}", flush=True)

    try:
        for message in consumer:
            key = message.key.decode("utf-8", errors="replace") if message.key else "-"
            try:
                event = parse_event(message.value)
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                raw = message.value
                print(
                    f"[{args.name}] SKIP partition={message.partition} "
                    f"offset={message.offset} key={key}: {exc}; raw={raw!r}",
                    flush=True,
                )
                consumer.commit()
                continue

            print(
                f"[{args.name}] partition={message.partition} offset={message.offset} "
                f"key={key} [{event['level'].upper()}] {event['source']}: {event['message']}",
                flush=True,
            )
            consumer.commit()
    finally:
        consumer.close()
        print(f"[{args.name}] остановлен", flush=True)


if __name__ == "__main__":
    main()

"""10 событий в telemetry. Ключ всегда source, поэтому один source — одна партиция."""

import argparse
import json

from kafka import KafkaProducer

BOOTSTRAP = "localhost:9092"
TOPIC = "telemetry"

EVENTS = [
    {"source": "tcp_collector", "message": "connection established", "level": "info"},
    {"source": "udp_collector", "message": "packet received", "level": "info"},
    {"source": "api_server", "message": "POST /telemetry 200", "level": "info"},
    {"source": "tcp_collector", "message": "bytes forwarded", "level": "info"},
    {"source": "udp_collector", "message": "checksum ok", "level": "info"},
    {"source": "api_server", "message": "POST /telemetry 500", "level": "error"},
    {"source": "tcp_collector", "message": "client closed", "level": "info"},
    {"source": "udp_collector", "message": "timeout waiting for ack", "level": "error"},
    {"source": "api_server", "message": "GET /health 200", "level": "info"},
    {"source": "tcp_collector", "message": "backpressure", "level": "warning"},
]


def make_producer():
    return KafkaProducer(
        bootstrap_servers=BOOTSTRAP,
        key_serializer=lambda key: key.encode("utf-8"),
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),
    )


def send_events():
    producer = make_producer()
    by_source = {}
    try:
        for event in EVENTS:
            meta = producer.send(TOPIC, key=event["source"], value=event).get(timeout=10)
            by_source.setdefault(event["source"], set()).add(meta.partition)
            print(
                f"отправлено: {event['source']} | {event['message']} "
                f"→ partition={meta.partition}, offset={meta.offset}"
            )
        producer.flush()
    finally:
        producer.close()

    print("--- маршрут по ключу ---")
    for source, partitions in by_source.items():
        if len(partitions) != 1:
            raise SystemExit(f"{source} разъехался по партициям {sorted(partitions)}")
        print(f"{source} → partition {next(iter(partitions))}")


def send_poison():
    # Без value_serializer: в топик попадают сырые байты, не JSON.
    producer = KafkaProducer(bootstrap_servers=BOOTSTRAP)
    try:
        meta = producer.send(TOPIC, key=b"broken", value=b"not-json{{{").get(timeout=10)
        producer.flush()
    finally:
        producer.close()
    print(f"битое сообщение → partition={meta.partition}, offset={meta.offset}")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--poison", action="store_true", help="отправить одно не-JSON сообщение")
    args = parser.parse_args()
    if args.poison:
        send_poison()
    else:
        send_events()


if __name__ == "__main__":
    main()

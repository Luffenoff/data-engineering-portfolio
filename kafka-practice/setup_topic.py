"""Создаёт топик telemetry: 3 партиции, replication factor 1."""

import time

from kafka.admin import KafkaAdminClient, NewPartitions, NewTopic
from kafka.errors import NoBrokersAvailable, TopicAlreadyExistsError, for_code

BOOTSTRAP = "localhost:9092"
TOPIC = "telemetry"
PARTITIONS = 3


def connect_admin():
    last_error = None
    for attempt in range(1, 31):
        try:
            return KafkaAdminClient(bootstrap_servers=BOOTSTRAP, client_id="telemetry-setup")
        except NoBrokersAvailable as exc:
            last_error = exc
            print(f"брокер недоступен, попытка {attempt}/30")
            time.sleep(2)
    raise SystemExit(f"Kafka не поднялась: {last_error}")


def check_topic_errors(response):
    # kafka-python 2.2 возвращает CreateTopicsResponse, а не dict future.
    for item in response.to_object()["topic_errors"]:
        code = item["error_code"]
        if code in (0, TopicAlreadyExistsError.errno):
            continue
        message = item.get("error_message") or for_code(code).message
        raise for_code(code)(message)


def partition_count(admin):
    described = admin.describe_topics([TOPIC])[0]
    if described.get("error_code"):
        raise SystemExit(f"не удалось описать топик: {described}")
    return len(described["partitions"])


def main():
    admin = connect_admin()
    try:
        existing = set(admin.list_topics())
        if TOPIC not in existing:
            check_topic_errors(admin.create_topics(
                [NewTopic(name=TOPIC, num_partitions=PARTITIONS, replication_factor=1)]
            ))
            print(f"создан {TOPIC}: partitions={PARTITIONS}, replication=1")
        else:
            current = partition_count(admin)
            if current < PARTITIONS:
                check_topic_errors(admin.create_partitions(
                    {TOPIC: NewPartitions(total_count=PARTITIONS)}
                ))
                print(f"{TOPIC}: партиций было {current}, стало {PARTITIONS}")
            elif current > PARTITIONS:
                print(
                    f"{TOPIC}: уже {current} партиций. "
                    "Kafka не уменьшает число партиций. Удали топик и запусти скрипт снова."
                )
            else:
                print(f"{TOPIC}: уже {PARTITIONS} партиции")

        print(f"{TOPIC}: partitions={partition_count(admin)}")
    finally:
        admin.close()


if __name__ == "__main__":
    main()

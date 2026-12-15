# Kafka: ключ, партиции, consumer group

Топик `telemetry`: 3 партиции, replication factor 1.  
Ключ сообщения — `source`. Один и тот же `source` всегда попадает в одну партицию.  
Два consumer с одним `group_id` делят партиции. Другая группа читает тот же топик со своей позиции.  
Битый JSON не останавливает чтение: строка в лог, offset коммитится, следующее сообщение обрабатывается.

Автосоздание топиков выключено (`KAFKA_AUTO_CREATE_TOPICS_ENABLE=false`), топик создаёт `setup_topic.py`.

## Запуск

Нужен Docker Desktop и Python 3.12. Системный `python` здесь 3.14, пакеты ставятся в `venv` (каталог в `.gitignore`).

```powershell
cd kafka-practice
docker compose up -d
py -3.12 -m venv venv
.\venv\Scripts\python.exe -m pip install -r requirements.txt
.\venv\Scripts\python.exe setup_topic.py
```

Два читателя одной группы — в разных терминалах:

```powershell
.\venv\Scripts\python.exe consumer.py --group telemetry-processors --name c1
.\venv\Scripts\python.exe consumer.py --group telemetry-processors --name c2
```

Потом отправка:

```powershell
.\venv\Scripts\python.exe producer.py
.\venv\Scripts\python.exe producer.py --poison
```

Пока оба consumer ещё висят в группе:

```powershell
docker compose exec kafka kafka-consumer-groups --bootstrap-server localhost:9092 --describe --group telemetry-processors
docker compose exec kafka kafka-consumer-groups --bootstrap-server localhost:9092 --describe --group telemetry-processors --members --verbose
```

Вторая группа читает тот же лог с начала и выходит, когда 8 секунд нет новых сообщений:

```powershell
.\venv\Scripts\python.exe consumer.py --group telemetry-audit --name audit --idle-ms 8000
```

FastAPI шлёт в тот же топик с `key=source` и ждёт ack:

```powershell
.\venv\Scripts\python.exe -m uvicorn fastapi_server:app --host 127.0.0.1 --port 8001
```

```powershell
Invoke-RestMethod http://127.0.0.1:8001/telemetry -Method Post -ContentType application/json -Body '{"source":"tcp_collector","message":"from fastapi","level":"info"}'
```

Ответ содержит `partition` и `offset`. `tcp_collector` приходит в ту же партицию, что и у producer.

Пустой топик заново — удалить его. Пересоздание контейнера данные не стирает: у образа объявлен volume, Compose его сохраняет.

```powershell
docker compose exec kafka kafka-topics --bootstrap-server localhost:9092 --delete --topic telemetry
.\venv\Scripts\python.exe setup_topic.py
```

## Прогон

10 событий, ключ = `source`:

| source | partition |
|---|---|
| tcp_collector | 0 |
| udp_collector | 2 |
| api_server | 0 |

`api_server` и `tcp_collector` оказались в одной партиции: партиционер считает murmur2(key) % 3, разные ключи могут совпасть. Обратное не случается — повтор того же `source` из партиции не уходит. Партиция 1 в этом прогоне пустая, её всё равно держит один из членов группы.

`c1` получил партицию 2, `c2` — партиции 0 и 1. Пересечения нет. Битый payload прочитал `c2` и пошёл дальше:

```text
[c2] SKIP partition=0 offset=7 key=broken: Expecting value: line 1 column 1 (char 0); raw=b'not-json{{{'
```

`kafka-consumer-groups --describe` в этот момент:

```text
GROUP                TOPIC      PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG  CONSUMER-ID
telemetry-processors telemetry  0          8               8               0    ...32e49987...
telemetry-processors telemetry  1          0               0               0    ...32e49987...
telemetry-processors telemetry  2          3               3               0    ...cbe8ba28...
```

`--members --verbose`:

```text
CONSUMER-ID     #PARTITIONS  ASSIGNMENT
...cbe8ba28...  1            telemetry(2)
...32e49987...  2            telemetry(0,1)
```

Группа `telemetry-audit` получила все три партиции и прочитала те же 10 событий плюс SKIP на битом. Её offset не связан с `telemetry-processors`.

FastAPI после этого: `tcp_collector` → partition 0, `udp_collector` → partition 2.

## Баг

`KafkaAdminClient.create_topics()` в kafka-python 2.2.15 возвращает `CreateTopicsResponse_v3`, а не словарь future. Пример из старых гайдов:

```python
admin.create_topics([...])[topic].result()
```

падает с `TypeError: 'CreateTopicsResponse_v3' object is not subscriptable`. Запрос при этом уже ушёл на брокер, топик создаётся, а скрипт думает, что нет. В `setup_topic.py` ответ разбирается через `response.to_object()["topic_errors"]`. Код 0 — успех, код 36 (`TOPIC_ALREADY_EXISTS`) — топик уже есть.

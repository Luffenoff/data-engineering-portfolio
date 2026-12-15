import asyncio
import json

from fastapi import FastAPI, HTTPException
from kafka import KafkaProducer
from kafka.errors import KafkaError
from pydantic import BaseModel

app = FastAPI()

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    key_serializer=lambda key: key.encode("utf-8"),
    value_serializer=lambda value: json.dumps(value).encode("utf-8"),
)

events: list[dict] = []


class TelemetryEvent(BaseModel):
    source: str
    message: str
    level: str = "info"


def publish(entry, source):
    meta = producer.send("telemetry", key=source, value=entry).get(timeout=10)
    producer.flush()
    return meta


@app.get("/health")
async def health():
    return {"status": "ok", "events_count": len(events)}


@app.post("/telemetry")
async def receive_telemetry(event: TelemetryEvent):
    entry = event.model_dump()
    loop = asyncio.get_running_loop()
    try:
        meta = await loop.run_in_executor(None, publish, entry, event.source)
    except KafkaError as exc:
        raise HTTPException(status_code=503, detail=f"kafka: {exc}") from exc

    events.append(entry)
    print(
        f"[{event.level.upper()}] {event.source}: {event.message} "
        f"→ partition={meta.partition}, offset={meta.offset}"
    )
    return {
        "received": True,
        "total": len(events),
        "partition": meta.partition,
        "offset": meta.offset,
    }


@app.get("/events")
async def get_events():
    return {"events": events}

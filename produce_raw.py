import json
from kafka import KafkaProducer
from dgp import generate_telemetry_events

TOPIC = "avionics.raw.telemetry"
BOOTSTRAP_SERVERS = ["localhost:9092"]

def _to_payload(event) -> dict:
    if hasattr(event, "model_dump"):
        return event.model_dump()
    if hasattr(event, "dict"):
        return event.dict()
    if isinstance(event, dict):
        return event
    return dict(vars(event))

def publish_events(
        flight_id: str = "flt_001",
        seed: int = 42,
        inject_faults: bool = True,
) -> int:
    producer = KafkaProducer(
        bootstrap_servers = BOOTSTRAP_SERVERS,
        key_serializer= lambda k: str(k).encode("utf-8"),
        value_serializer=lambda v: json.dumps(v, default=str).encode("utf-8"),
    )

    events = generate_telemetry_events(
        flight_id=flight_id,
        seed=seed,
        inject_faults=inject_faults
    )

    sent = 0
    for ev in events:
        payload = _to_payload(ev)
        key = payload.get("flight_id", flight_id)
        producer.send(TOPIC, key=key, value=payload)
        sent += 1

        producer.flush()
        producer.close()
        return sent

if __name__ == "__main__":
    count = publish_events()
    print(f"Published {count} events to topic '{TOPIC}'")
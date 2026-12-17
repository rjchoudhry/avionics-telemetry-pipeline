from datetime import datetime, timezone
import json
from pathlib import Path
from kafka import KafkaConsumer
from typing import Optional

TOPIC = "avionics.raw.telemetry"
BOOTSTRAP_SERVERS = ["localhost:9092"]
GROUP_ID = "bronze-telemetry-lander"
BRONZE_DIR = Path("data/bronze/avionics_raw_telemetry")

def _decode_value(raw_bytes: Optional[bytes]):
    if raw_bytes is None:
        return None
    text = raw_bytes.decode("utf-8", errors="replace")
    try:
        return json.loads(text)
    except json.JSONDecodeError:
        return {"_raw_text": text}

def consume_to_bronze(
        max_batches: Optional[int] = None,
        poll_timeout_ms: int = 1000,
        max_records_per_batch: int = 500,
) -> int:
    BRONZE_DIR.mkdir(parents=True, exist_ok=True)

    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        group_id=GROUP_ID,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        max_poll_records=max_records_per_batch,
        key_deserializer=lambda k: k.decode("utf-8", errors="replace"),
        value_deserializer=None
    )

    today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    out_file = BRONZE_DIR / f"ingest_date={today}" / "events.jsonl"
    out_file.parent.mkdir(parents=True, exist_ok=True)

    total_written = 0
    batches_processed = 0

    try:
        while True:
            polled = consumer.poll(timeout_ms=poll_timeout_ms)
            batch_records = []

            for _tp, records in polled.items():
                for rec in records:
                    envelope = {
                        "ingested_at_utc": datetime.now(timezone.utc).isoformat(),
                        "topic": rec.topic,
                        "partition": rec.partition,
                        "offset" : rec.offset,
                        "key" : rec.key,
                        "payload" : _decode_value(rec.value)
                    }
                    batch_records.append(json.dumps(envelope, default=str))

            if batch_records:
                # 1. write raw records to Bronze on disk first
                with out_file.open("a", encoding="utf-8") as f:
                    f.write("\n".join(batch_records) + "\n")

                # 2. Commit offsets only after disk write succeeds

                total_written += len(batch_records)
                print(f"Wrote {len(batch_records)} events (total={total_written}) -> {out_file}")

            batches_processed += 1
            if max_batches is not None and batches_processed >= max_batches:
                break

    except KeyboardInterrupt:
        print("\nStopped consumer cleanly.")
    finally:
        consumer.close()

    return total_written

if __name__ == "__main__":
    consume_to_bronze()
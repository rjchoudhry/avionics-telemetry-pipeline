from pydantic import ValidationError
from dgp import generate_telemetry_events
from schema import TelemetryEvent, in_bounds
import pandas as pd
from pathlib import Path

def process_events(raw_events: list[dict], out_dir: str = "data/mvp") -> tuple[list[dict], list[dict]]:
    clean: list[dict] = []
    quarantine: list[dict] = []
    seen_keys: set[tuple] = set()

    for rec in raw_events:
        try:
            event = TelemetryEvent.model_validate(rec)
        except ValidationError as exc:
            quarantine.append({"reason": f"schema_error: {exc.errors()}"})
            continue

        #1. Dedup keys
        dedup_key = (
            event.aircraft_id,
            event.flight_id,
            event.channel,
            event.seq_num,
            event.event_timestamp_ms,
        )

        if dedup_key in seen_keys:
            continue
        seen_keys.add(dedup_key)

        # 2. Quarantine physically impossible readings
        if not in_bounds(event):
            quarantine.append({"reason": "out_of_bounds", "record": event.model_dump()})
            continue

        clean.append(event.model_dump())

        # 3. reorder chroconotlogically
        clean.sort(key=lambda r: (r["event_timestamp_ms"], r["seq_num"]))

        # 4. Write Parquet files
        out_path = Path(out_dir)
        out_path.mkdir(parents=True, exist_ok=True)

        clean_df = pd.DataFrame(
            clean,
            columns=[
                "aircraft_id",
                "flight_id",
                "seq_num",
                "event_timestamp_ms",
                "ingest_timestamp_ms",
                "channel",
                "value",
                "unit"
            ],
        )
        quarantine_df = pd.DataFrame(
            quarantine,
            columns=["reason", "record"]
        )
        
        clean_df.to_parquet(out_path / "clean.parquet", index=False)
        quarantine_df.to_parquet(out_path / "quarantine.parquet", index=False)

        return clean, quarantine

if __name__ == "main":
    raw = generate_telemetry_events(duration_sec=1.0, inject_faults=True)
    clean, quarantine = process_events(raw)
    print(f"Raw: {len(raw)} | Clean: {len(clean)} | Quarantine: {len(quarantine)}")
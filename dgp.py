import math
import random
from schema import CHANNELS

def generate_telemetry_events(
        aircraft_id: str = "ac-01",
        flight_id: str = "flt-001",
        duration_sec: float = 2.0,
        start_ms: int = 1_765_584_000_000,
        seed: int = 42,
        inject_faults: bool = True,
) -> list[dict]:
    rng = random.Random(seed)
    events: list[dict] = []
    seq = 0

    #1 generate normal readings
    for ch, spec in CHANNELS.items():
        steps_ms = max(1, int(1000.0 / spec["hz"]))
        count = max(1, int(duration_sec * spec["hz"]))
        for i in range(count):
            t_ms = start_ms + i * steps_ms
            val = round(100.0 + 10.0 * math.sin(i * 0.2) + rng.uniform(-0.5, 0.5), 2)
            if ch == "bus_voltage_v":
                val = round(28.0 + 0.3 * math.sin(i * 0.2) + rng.uniform(-0.05, 0.05), 2)
            events.append({
                "aircraft_id" : aircraft_id,
                "flight_id" : flight_id,
                "seq_num" : seq,
                "event_timestamp_ms" : t_ms,
                "ingest_timestamp_ms" : t_ms + 20,
                "channel" : ch,
                "value" : val,
                "unit": spec["unit"],
            })
            seq += 1

    # 2 sort by time
    events.sort(key = lambda r: (r["event_timestamp_ms"], r["seq_num"]))
    if not inject_faults:
        return events

    # 3 Inject faults
    out: list[dict] = []
    pre_val: dict[str, object] = {}
    for ev in events:
        rec = dict(ev)
        ch = rec["channel"]
        roll = rng.random()

        if roll < 0.04 and ch in pre_val:
            rec["value"] = pre_val[ch]
        elif roll < 0.08:
            rec["value"] = 99999.0
        elif roll < 0.12:
            rec["event_timestamp_ms"] = max(0, rec["event_timestamp_ms"] - 2000)
        elif roll < 0.15:
            rec["value"] = "BAD_READING"

        pre_val[ch] = rec["value"]
        out.append(rec)

        if rng.random() < 0.04:
            out.append(dict(rec))

    return out

if __name__ == "__main__":
    sample = generate_telemetry_events(duration_sec=1.0, inject_faults=True)
    print(f"Total events: {len(sample)} | First event: {sample[0]}")


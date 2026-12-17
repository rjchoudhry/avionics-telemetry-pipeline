from dgp import generate_telemetry_events
from ingest import process_events
from model_and_test import build_marts_and_test

def run_pipeline(flight_id: str = "flt-001", seed: int= 42, inject_faults: bool = True) -> None:
    partition_dir = f"data/mvp/flight_id={flight_id}"

    # 1 generate raw telemetry

    raw = generate_telemetry_events(flight_id=flight_id, duration_sec = 2.0, seed=seed, inject_faults=inject_faults)

    # 2. Validate, dedupe, sort and overwrite this partition's Parquet files (idempotent!)
    process_events(raw, out_dir=partition_dir)

    # 3. build_marts_and_test(data_dir=partition_dir)
    build_marts_and_test(data_dir=partition_dir)

if __name__ == "__main__":
    run_pipeline(flight_id="flt_001" , seed=42, inject_faults=True)
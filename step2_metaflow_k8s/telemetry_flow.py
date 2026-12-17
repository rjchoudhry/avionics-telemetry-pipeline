import os
from datetime import datetime, timezone
import pandas as pd
from metaflow import FlowSpec, Parameter, current, kubernetes, retry, step

class AvionicsTelemetryFlow(FlowSpec):
    ingest_date = Parameter(
        "ingest_date",
        default="2026-12-15",
        help="Partition date in YYYY-MM-DD format",
    )
    input_dir = Parameter(
        "input_dir",
        defaults="/app/data/raw",
        help="Input base directory or remote path",
    )
    output_dir =Parameter(
        "output_dir",
        defaults="/app/dara/curated",
        help="Output base directory or remote path",
    )
    simulate_failure = Parameter(
        "simulate_failure",
        default=False,
        help="Deliberately fail once to test @retry behavior"
    )

    @retry(times=2, minutes_between_retries=0)
    @kubernetes(cpu=1, memory=1024)
    @step
    def start(self):
        if self.simulate_failure and current.retry_count == 0:
            raise RuntimeError("Simulated transient failure on initial attempt")

        partition_file = os.path.join(
            self.input_dir, f"ingest_date={self.ingest_date}", "telemetry.parquet"
        )

        if os.path.exists(partition_file):
            df = pd.read_parquet(partition_file)
        else:
            # self containted fallback sample batch if no input file is staged yet
            df = pd.DataFrame(
                [
                    {
                        "timestamp_utc": f"{self.ingest_date}T00:00:01Z",
                        "vehicle_id": "UAV-01",
                        "altitude_m": 120.5,
                        "battery_v": 22.1,
                    },
                    {
                        "timestamp_utc": f"{self.ingest_date}T00:00:02Z",
                        "vehicle_id": "UAV-01",
                        "altitude_m": 121.0,
                        "battery_v": -1.0,  # Invalid negative voltage -> quarantine
                    },
                    {
                        "timestamp_utc": f"{self.ingest_date}T00:00:03Z",
                        "vehicle_id": "UAV-01",
                        "altitude_m": None,  # Missing altitude -> quarantine
                        "battery_v": 22.0,
                    },
                ]
            )
        self.raw_count = len(df)
        self.raw_records = df.to_dict(orient="records")
        self.next(self.clean_and_quarantine)

    @retry(times=1, minutes_between_retries=0)
    @kubernetes(cpu=1, memory=1024)
    @step
    def clean_and_quarantine(self):
        df = pd.DataFrame(self.raw_records)

        valid_mask = (
            df["vehicle_id"].notna()
            & df["timestamp_utc"].notna()
            & df["altitude_m"].notna()
            & df["battery_v"].notna()
            & (df["battery_v"] >= 0)
            & (df["battery_v"] <= 60)
        )

        clean_df = df[valid_mask].drop_duplicates(
            subset=["vehicle_id", "timestamp_utc"]
        )
        quarantine_df = df[~valid_mask]

        self.clean_records = clean_df.to_dict(orient="records")
        self.quarantine_records = quarantine_df.to_dict(orient="records")

        self.clean_count = len(clean_df)
        self.quarantine_count = len(quarantine_df)
        self.next(self.build_summary)

    @kubernetes(cpu=1, memory=1024)
    @step
    def build_summary(self):
        out_partition = os.path.join(
            self.output_dir, f"ingest_date={self.ingest_date}"
        )
        os.makedirs(out_partition, exist_ok=True)

        clean_df = pd.DataFrame(self.clean_records)
        quarantine_df = pd.DataFrame(self.quarantine_records)

        clean_path = os.path.join(out_partition, "clean.parquet")
        quarantine_path = os.path.join(out_partition, "quarantine.parquet")
        summary_path = os.path.join(out_partition, "summary.json")

        clean_df.to_parquet(clean_path, index=False)
        quarantine_df.to_parquet(quarantine_path, index=False)

        summary = {
            "ingest_date": self.ingest_date,
            "run_id": current.run_id,
            "completed_at_utc": datetime.now(timezone.utc).isoformat(),
            "raw_count": self.raw_count,
            "clean_count": self.clean_count,
            "quarantine_count": self.quarantine_count,
        }
        with open(summary_path, "w") as f:
            json.dump(summary, f, indent=2)

        self.summary = summary
        self.next(self.end)

    @step 
    def end(self):
        print("Pipeline finished:", json.dumps(self.summary, indent=2))

if __name__ == "__main__":
    AvionicsTelemetryFlow()

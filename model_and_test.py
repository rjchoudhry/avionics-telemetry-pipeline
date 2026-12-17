from pathlib import Path
import duckdb

def build_marts_and_test(data_dir: str = "data/mvp") -> None:
    base = Path(data_dir)
    clean_path = str(base / "clean.parquet")
    quarantine_path = str(base / "quarantine.parquet")

    con = duckdb.connect()

    # 1. Analytical summary mart per channel
    channel_summary = con.execute(f"""
        SELECT
            channel,
            unit,
            COUNT(*) AS n_readings,
            ROUND(AVG(value), 3) AS avg_val,
            ROUND(MIN(value), 3) AS min_val,
            ROUND(MAX(value), 3) AS max_val

        FROM read_parquet('{clean_path}')
        GROUP BY channel, unit
        ORDER BY channel
    """).df()

    # 2. Quarantine audit mart by failure reason
    quarantine_summary = con.execute(f"""
        SELECT
            reason,
            COUNT(*) AS n_quarantined
        FROM read_parquet('{quarantine_path}')
        GROUP BY reason
        ORDER BY n_quarantined DESC
    """).df()

    # 3. Basic automated quality assertions
    clean_count = con.execute(f"SELECT COUNT(*) FROM read_parquet('{clean_path}')").fetchone()[0]
    null_count = con.execute(f"""
        SELECT COUNT(*) FROM read_parquet('{clean_path}')
        WHERE value IS NULL OR event_timestamp_ms is NULL or channel IS NULL
    """).fetchone()[0]

    assert clean_count > 0, "Expectd non-empty clean telemetry"
    assert null_count == 0, f"Found {null_count} null critical fields in clean data"

    channel_summary.to_parquet(base / "mart_channel_summary.parquet", index=False)
    quarantine_summary.to_parquet(base / "mart_quarantine_summary.parquet", index=False)

    print("Channel Summary: \n", channel_summary)
    print("\nQuarantine Summary:\n", quarantine_summary)
    print("\nQuality checks passed.")

    if __name__ == "__main__":
        build_marts_and_test()
          
import os
from pathlib import Path
import subprocess

DEFAULT_PROJECT = os.getenv("GCP_PROJECT_ID", "your-gcp-project")
DEFAULT_BUCKET = os.getenv("GCS_BUCKET", "your-gcs-bucket")
DEFAULT_DATASET = os.getenv("BQ_DATASET", f"{DEFAULT_PROJECT}:avionics_telemetry")
DEFAULT_LOCATION = os.getenv("BQ_LOCATION", "us-west1")


def upload_and_load_parquet(
    local_parquet: str | Path,
    gcs_prefix: str,
    table_name: str,
    ingest_date: str | None = None,
    partition_field: str | None = None,
    cluster_fields: str | None = None,
    bucket: str = DEFAULT_BUCKET,
    dataset: str = DEFAULT_DATASET,
    location: str = DEFAULT_LOCATION,
    replace: bool = True,
) -> str:
    """Upload a local parquet file or Spark folder to GCS and load to BQ."""
    path = Path(local_parquet)
    if not path.exists():
        raise FileNotFoundError(f"Parquet path not found: {path}")

    prefix = gcs_prefix.strip("/")
    base_uri = (
        f"gs://{bucket}/{prefix}/ingest_date={ingest_date}/{path.name}"
        if ingest_date
        else f"gs://{bucket}/{prefix}/{path.name}"
    )

    if path.is_dir():
        parquet_files = list(path.rglob("*.parquet"))
        if not parquet_files:
            raise FileNotFoundError(f"No .parquet files found in directory: {path}")

        subprocess.run(
            ["gcloud", "storage", "cp", "-r", f"{path}/.", base_uri],
            check=True,
        )
        if ingest_date:
            bq_source = f"{base_uri.rstrip('/')}/ingest_date={ingest_date}/*.parquet"
        else:
            bq_source = f"{base_uri.rstrip('/')}/*.parquet"
    else:
        subprocess.run(
            ["gcloud", "storage", "cp", str(path), base_uri],
            check=True,
        )
        bq_source = base_uri

    bq_cmd = [
        "bq",
        "load",
        f"--location={location}",
        "--source_format=PARQUET",
    ]
    if replace:
        bq_cmd.append("--replace")
    if partition_field:
        bq_cmd.extend([
            f"--time_partitioning_field={partition_field}",
            "--time_partitioning_type=DAY",
        ])
    if cluster_fields:
        cleaned_clusters = ",".join(
            col.strip() for col in cluster_fields.split(",") if col.strip()
        )
        if cleaned_clusters:
            bq_cmd.append(f"--clustering_fields={cleaned_clusters}")

    bq_cmd.extend([f"{dataset}.{table_name}", bq_source])
    subprocess.run(bq_cmd, check=True)

    return base_uri
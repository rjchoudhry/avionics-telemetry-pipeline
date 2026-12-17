from pathlib import Path
import os
from typing import Optional
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from gcs_methods.bq_helper import upload_and_load_parquet
import argparse

# Initialize local Sparksession for single machine dev and testing
def build_spark(app_name: str= "avionics-bronze-to-silver") -> SparkSession:
    # run locally across available cores
    return (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )

# Read Bronze JSONL, deduplicated events, flag invalid/out-of-range rows, write silver + quarantine
def transform_bronze_to_silver(
        spark: SparkSession,
        bronze_path: str,
        silver_path: str,
        quarantine_path: str,
        ingest_date: Optional[str] = None,
) -> None:
    # read raw append only JSONL recoreds from Bronze without changing them
    raw_df = spark.read.json(bronze_path)

    # flatten nested payload fields so we can apply windowing and validation rules cleanly
    flat_df = raw_df.select(
        F.col("ingested_at_utc"),
        F.col("topic"),
        F.col("partition").cast("int").alias("kafka_partition"),
        F.col("offset").cast("long").alias("kafka_offset"),
        F.col("key").alias("message_key"),
        F.col("payload.aircraft_id").alias("aircraft_id"),
        F.col("payload.flight_id").alias("flight_id"),
        F.col("payload.seq_num").cast("long").alias("seq_num"),
        F.col("payload.event_timestamp_ms").cast("long").alias("event_timestamp_ms"),
        F.col("payload.ingest_timestamp_ms").cast("long").alias("ingest_timestamp_ms"),
        F.col("payload.channel").alias("channel"),
        F.col("payload.value").cast("double").alias("value"),
        F.col("payload.unit").alias("unit"),
    )

    # rank duplicate events per flight/sequence/channel so the earliest arrival is row 1
    dedup_window = Window.partitionBy("flight_id", "seq_num", "channel").orderBy(
        F.col("ingested_at_utc").asc(),
        F.col("kafka_offset").asc(),
    )
    ranked_df = flat_df.withColumn("dup_rank", F.row_number().over(dedup_window))

    # Flag duplicates, missing required fields, or physically inporssible sensor readings

    validated_df = ranked_df.withColumn(
        "quarantine_reason",
        F.when(F.col("dup_rank") > 1, F.lit("duplicate_event"))
        .when(
            F.col("flight_id").isNull()
            | F.col("seq_num").isNull()
            | F.col("channel").isNull()
            | F.col("value").isNull(),
            F.lit("missing_required_field"),
        )
        .when(
            (F.col("channel") == "airspeed_kts")
            & ((F.col("value") < 0.0) | (F.col("value") > 600.0)),
            F.lit("airspeed_out_of_bounds"),
        )
        .otherwise(F.lit(None)),
    )

    # attach a real DATE partition column so it stays in Parquet schema for BQ
    if ingest_date:
         date_col = F.to_date(F.lit(ingest_date))
    else:
         date_col = F.to_date(F.col("ingested_at_utc"))

    enriched_df = validated_df.withColumn("ingest_date", date_col)

    # write valid, deduplicated telemetry to silver
    silver_df = (
         enriched_df.filter(F.col("quarantine_reason").isNull())
         .drop("dup_rank", "quarantine_reason")
         .repartition(1)
    )

    silver_target = (
         f"{silver_path}/ingest_date={ingest_date}" if ingest_date else silver_path
    )
    silver_df.write.mode("overwrite").parquet(silver_target)

    # write quarantine records with reasons so bad rows remain auditable
    quarantine_df = (
        enriched_df.filter(F.col("quarantine_reason").isNotNull())
        .repartition(1)
    )
    quarantine_target = (
        f"{quarantine_path}/ingest_date={ingest_date}"
        if ingest_date
        else quarantine_path
    )
    quarantine_df.write.mode("overwrite").parquet(quarantine_target)

    if os.getenv("SYNC_TO_BQ", "0") == "1":
         # uploade clean silver parquet to BQ
        upload_and_load_parquet(
              local_parquet=silver_path,
              gcs_prefix="silver/telemetry",
              table_name="telemetry_silver",
              ingest_date=ingest_date,
              cluster_fields="aircraft_id, channel"
        )

        # uploade quarantine parquet to BQ
        if quarantine_path and Path(quarantine_path).exists():
            upload_and_load_parquet(
                local_parquet=quarantine_path,
                gcs_prefix="quarantine/telemetry",
                table_name="telemetry_quarantine",
                ingest_date=ingest_date,
                cluster_fields="aircraft_id, channel"
            )

if __name__ == "__main__":

    parser = argparse.ArgumentParser(
         description="Tranform Bronze JSONL to Silver & Quarantine Parquet"
    )
    parser.add_argument(
         "--ingest-date",
         default="2026-12-14",
         help="Target partition date in YYYY-MM-DD format",
    )
    args = parser.parse_args()

    data_root = Path("data")
    bronze_file = (
            data_root
            / "bronze/avionics_raw_telemetry/ingest_date=2026-12-14/events.jsonl"
    )
    silver_out = data_root / "silver/avionics_telemetry"
    quarantine_out = data_root / "quarantine/avionics_telemetry"

    spark = build_spark()
    try:
            transform_bronze_to_silver(
                spark=spark,
                bronze_path=str(bronze_file),
                silver_path=str(silver_out),
                quarantine_path=str(quarantine_out),
                ingest_date=args.ingest_date,
        )
    finally:
        spark.stop()
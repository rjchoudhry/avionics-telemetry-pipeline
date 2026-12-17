with source as (
    select *
    from read_parquet('../data/silver/avionics_telemetry/**/*.parquet', hive_partitioning = true)
)

select
    aircraft_id,
    flight_id,
    cast(seq_num as bigint) as seq_num,
    cast(event_timestamp_ms as bigint) as event_timestamp_ms,
    cast(ingest_timestamp_ms as bigint) as ingest_timestamp_ms,
    ingested_at_utc,
    topic,
    cast(kafka_partition as integer) as kafka_partition,
    cast(kafka_offset as bigint) as kafka_offset,
    message_key,
    channel,
    cast(value as double) as value,
    unit,
    cast(ingest_date as date) as ingest_date
from source
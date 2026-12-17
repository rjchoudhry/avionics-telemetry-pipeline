with silver as (
    select * 
    from {{ ref('stg_telemetry_silver')}}
)

select
    ingest_date,
    flight_id,
    aircraft_id,
    channel,
    unit,
    count(*) as valid_sample_count,
    min(value) as min_value,
    avg(value) as avg_value,
    max(value) as max_value,
    max(event_timestamp_ms) as latest_event_timestamp_ms,
from silver,
group by
    ingest_date,
    flight_id,
    aircraft_id,
    channel,
    unit
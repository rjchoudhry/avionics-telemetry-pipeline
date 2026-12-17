with quarantine as (
    select *
    from {{ ref('stg_telemetry_quarantine')}}
)

select 
    ingest_date,
    coalesce(channel, 'unknown_channel') as channel,
    coalesce(quarantine_reason, 'unspecified_reason') as quarantine_reason,
    count(*) as quarantine_count
from quarantine
group by 
    ingest_date,
    coalesce(channel, 'unknown_channel'),
    coalesce(quarantine_reason, 'unspecified_reason')
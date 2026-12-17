-- 1. Gold Mart: Telemetry summary per ingest_date, aircraft, flight, and sensor channel
CREATE OR REPLACE TABLE `${GCP_PROJECT_ID}.avionics_telemetry.telemetry_flight_channel_summary` AS
SELECT
  ingest_date,
  aircraft_id,
  flight_id,
  channel,
  unit,
  COUNT(*) AS reading_count,
  MIN(value) AS min_value,
  MAX(value) AS max_value,
  AVG(value) AS avg_value,
  MIN(event_timestamp_ms) AS first_event_ts_ms,
  MAX(event_timestamp_ms) AS last_event_ts_ms,
  CURRENT_TIMESTAMP() AS built_at_utc
FROM `${GCP_PROJECT_ID}.avionics_telemetry.telemetry_silver`
GROUP BY
  ingest_date,
  aircraft_id,
  flight_id,
  channel,
  unit;

-- 2. Gold Mart: Quarantine / data-quality audit summary by reason
CREATE OR REPLACE TABLE `${GCP_PROJECT_ID}.avionics_telemetry.telemetry_quarantine_summary` AS
SELECT
  ingest_date,
  aircraft_id,
  flight_id,
  channel,
  quarantine_reason,
  COUNT(*) AS quarantined_count,
  CURRENT_TIMESTAMP() AS built_at_utc
FROM `${GCP_PROJECT_ID}.avionics_telemetry.telemetry_quarantine`
GROUP BY
  ingest_date,
  aircraft_id,
  flight_id,
  channel,
  quarantine_reason;

CREATE SOURCE IF NOT EXISTS fhir_event_stream (
    event_id VARCHAR,
    patient_id VARCHAR,
    facility VARCHAR,
    source_system VARCHAR,
    event_type VARCHAR,
    code VARCHAR,
    display_name VARCHAR,
    dose_or_value VARCHAR,
    event_ts TIMESTAMP
) WITH (
    connector = 'kafka',
    topic = 'fhir.patient.events',
    properties.bootstrap.server = 'redpanda:9092',
    scan.startup.mode = 'earliest'
) FORMAT PLAIN ENCODE JSON;

CREATE MATERIALIZED VIEW IF NOT EXISTS veteran_unified_timeline AS
SELECT
    patient_id,
    facility,
    source_system,
    event_type,
    code,
    display_name,
    dose_or_value,
    event_ts
FROM fhir_event_stream;

CREATE MATERIALIZED VIEW IF NOT EXISTS drug_collision_alerts AS
SELECT
    a.patient_id,
    a.display_name AS active_med,
    a.facility AS active_facility,
    b.display_name AS incoming_med,
    b.facility AS ordering_facility,
    'CRITICAL_BLEED_RISK_BLOCKED' AS safety_status,
    b.event_ts AS detected_at
FROM fhir_event_stream a
JOIN fhir_event_stream b
  ON a.patient_id = b.patient_id
WHERE a.event_type = 'MedicationRequest'
  AND b.event_type = 'MedicationRequest'
  AND a.code = 'RxNorm:11289' -- Warfarin
  AND b.code = 'RxNorm:1191'  -- Aspirin 325mg
  AND b.event_ts >= a.event_ts;

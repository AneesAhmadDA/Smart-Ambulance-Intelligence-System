BEGIN;

-- ============================================================
-- PHASE 9
-- Phase 7 PostgreSQL Gold / Warehouse Merge
-- ============================================================
--
-- Source:
--   staging.phase7_*
--
-- Target:
--   warehouse.*
--
-- Idempotency:
--   record_hash UNIQUE constraint
--   ON CONFLICT (record_hash) DO NOTHING
--
-- ============================================================


-- ============================================================
-- 1. EMERGENCY ANALYTICS
-- ============================================================

INSERT INTO warehouse.emergency_analytics
(
    incident_id,
    event_id,
    event_timestamp,
    incident_type,
    severity,
    latitude,
    longitude,
    zone_id,
    status,
    ambulance_id,
    dispatch_event_type,
    dispatch_priority,
    dispatch_center_id,
    speed_kmh,
    fuel_level_pct,
    engine_temperature_c,
    battery_voltage,
    ambulance_status,
    ambulance_latitude,
    ambulance_longitude,
    record_hash
)
SELECT
    incident_id,
    event_id,
    event_timestamp,
    incident_type,
    severity,
    latitude,
    longitude,
    zone_id,
    status,
    ambulance_id,
    dispatch_event_type,
    dispatch_priority,
    dispatch_center_id,
    speed_kmh,
    fuel_level_pct,
    engine_temperature_c,
    battery_voltage,
    ambulance_status,
    ambulance_latitude,
    ambulance_longitude,
    record_hash
FROM staging.phase7_emergency
ON CONFLICT (record_hash) DO NOTHING;


-- ============================================================
-- 2. AMBULANCE ANALYTICS
-- ============================================================

INSERT INTO warehouse.ambulance_analytics_snapshot
(
    ambulance_id,
    event_timestamp,
    event_date,
    latitude,
    longitude,
    speed_kmh,
    heading,
    fuel_level_pct,
    engine_temperature_c,
    battery_voltage,
    status,
    operational_state,
    record_hash
)
SELECT
    ambulance_id,
    event_timestamp,
    event_date,
    latitude,
    longitude,
    speed_kmh,
    heading,
    fuel_level_pct,
    engine_temperature_c,
    battery_voltage,
    status,
    operational_state,
    record_hash
FROM staging.phase7_ambulance
ON CONFLICT (record_hash) DO NOTHING;


-- ============================================================
-- 3. HOSPITAL ANALYTICS
-- ============================================================

INSERT INTO warehouse.hospital_analytics_snapshot
(
    hospital_id,
    event_timestamp,
    event_date,
    status,
    emergency_beds_total,
    emergency_beds_available,
    emergency_beds_occupied,
    emergency_load_pct,
    icu_beds_total,
    icu_beds_available,
    icu_beds_occupied,
    icu_load_pct,
    is_high_load,
    record_hash
)
SELECT
    hospital_id,
    event_timestamp,
    event_date,
    status,
    emergency_beds_total,
    emergency_beds_available,
    emergency_beds_occupied,
    emergency_load_pct,
    icu_beds_total,
    icu_beds_available,
    icu_beds_occupied,
    icu_load_pct,
    is_high_load,
    record_hash
FROM staging.phase7_hospital
ON CONFLICT (record_hash) DO NOTHING;


-- ============================================================
-- 4. ZONE ANALYTICS
-- ============================================================

INSERT INTO warehouse.zone_analytics_snapshot
(
    zone_id,
    unique_incidents,
    emergency_observations,
    average_severity_rank,
    low_severity_observations,
    medium_severity_observations,
    high_severity_observations,
    critical_severity_observations,
    record_hash
)
SELECT
    zone_id,
    unique_incidents,
    emergency_observations,
    average_severity_rank,
    low_severity_observations,
    medium_severity_observations,
    high_severity_observations,
    critical_severity_observations,
    record_hash
FROM staging.phase7_zone
ON CONFLICT (record_hash) DO NOTHING;


-- ============================================================
-- 5. KPI SUMMARY
-- ============================================================

INSERT INTO warehouse.kpi_summary
(
    total_ambulances,
    active_emergencies,
    available_ambulances,
    ambulances_on_mission,
    out_of_service_ambulances,
    hospitals_under_high_load,
    average_hospital_emergency_load_pct,
    average_icu_load_pct,
    batch_generated_timestamp,
    record_hash
)
SELECT
    total_ambulances,
    active_emergencies,
    available_ambulances,
    ambulances_on_mission,
    out_of_service_ambulances,
    hospitals_under_high_load,
    average_hospital_emergency_load_pct,
    average_icu_load_pct,
    batch_generated_timestamp,
    record_hash
FROM staging.phase7_kpi
ON CONFLICT (record_hash) DO NOTHING;


-- ============================================================
-- COMMIT
-- ============================================================

COMMIT;
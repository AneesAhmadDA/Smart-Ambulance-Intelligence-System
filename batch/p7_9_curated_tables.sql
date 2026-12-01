-- ============================================================
-- P7.9 — CURATED ANALYTICAL LAYER
-- HIVE 4.1.0 EXTERNAL TABLES
-- ============================================================

USE default;


-- ============================================================
-- 1. EMERGENCY ANALYTICS
-- ============================================================

DROP TABLE IF EXISTS curated_emergency_analytics;

CREATE EXTERNAL TABLE curated_emergency_analytics
(
    event_id STRING,
    event_timestamp TIMESTAMP,
    incident_id STRING,
    incident_type STRING,
    severity STRING,
    latitude DOUBLE,
    longitude DOUBLE,
    zone_id STRING,
    status STRING,

    ambulance_id STRING,
    dispatch_event_type STRING,
    dispatch_priority STRING,
    dispatch_center_id STRING,

    speed_kmh DOUBLE,
    heading DOUBLE,
    fuel_level_pct DOUBLE,
    engine_temperature_c DOUBLE,
    battery_voltage DOUBLE,
    ambulance_status STRING
)
STORED AS PARQUET
LOCATION 'hdfs://namenode:8020/data/curated/emergency_analytics';


-- ============================================================
-- 2. AMBULANCE ANALYTICS
-- ============================================================

DROP TABLE IF EXISTS curated_ambulance_analytics;

CREATE EXTERNAL TABLE curated_ambulance_analytics
(
    ambulance_id STRING,
    event_timestamp TIMESTAMP,

    latitude DOUBLE,
    longitude DOUBLE,
    speed_kmh DOUBLE,
    heading DOUBLE,
    fuel_level_pct DOUBLE,
    engine_temperature_c DOUBLE,
    battery_voltage DOUBLE,

    status STRING,

    event_year INT,
    event_month INT,
    event_day INT,
    event_hour INT,
    event_minute INT,
    event_day_of_week INT,

    speed_band STRING,
    fuel_band STRING,
    engine_temperature_band STRING,
    battery_voltage_band STRING
)
STORED AS PARQUET
LOCATION 'hdfs://namenode:8020/data/curated/ambulance_analytics';


-- ============================================================
-- 3. HOSPITAL ANALYTICS
-- ============================================================

DROP TABLE IF EXISTS curated_hospital_analytics;

CREATE EXTERNAL TABLE curated_hospital_analytics
(
    hospital_id STRING,
    event_timestamp TIMESTAMP,

    emergency_beds_total INT,
    emergency_beds_available INT,
    emergency_beds_occupied INT,
    emergency_utilization_pct DOUBLE,
    emergency_availability_pct DOUBLE,

    icu_beds_total INT,
    icu_beds_available INT,
    icu_beds_occupied INT,
    icu_utilization_pct DOUBLE,
    icu_availability_pct DOUBLE,

    status STRING,

    event_year INT,
    event_month INT,
    event_day INT,
    event_hour INT,
    event_minute INT,
    event_day_of_week INT
)
STORED AS PARQUET
LOCATION 'hdfs://namenode:8020/data/curated/hospital_analytics';


-- ============================================================
-- 4. ZONE ANALYTICS
-- ============================================================

DROP TABLE IF EXISTS curated_zone_analytics;

CREATE EXTERNAL TABLE curated_zone_analytics
(
    zone_id STRING,
    unique_incidents BIGINT,
    emergency_observations BIGINT,
    average_severity_rank DOUBLE,

    low_severity_observations BIGINT,
    medium_severity_observations BIGINT,
    high_severity_observations BIGINT,
    critical_severity_observations BIGINT
)
STORED AS PARQUET
LOCATION 'hdfs://namenode:8020/data/curated/zone_analytics';


-- ============================================================
-- 5. KPI SUMMARY
-- ============================================================

DROP TABLE IF EXISTS curated_kpi_summary;

CREATE EXTERNAL TABLE curated_kpi_summary
(
    total_ambulances BIGINT,
    active_emergencies BIGINT,
    available_ambulances BIGINT,
    ambulances_on_mission BIGINT,
    out_of_service_ambulances BIGINT,
    hospitals_under_high_load BIGINT,

    average_hospital_emergency_load_pct DOUBLE,
    average_icu_load_pct DOUBLE,

    batch_generated_timestamp TIMESTAMP
)
STORED AS PARQUET
LOCATION 'hdfs://namenode:8020/data/curated/kpi_summary';
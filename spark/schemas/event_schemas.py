from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    TimestampType,
    DoubleType,
    IntegerType,
)


# ============================================================
# P6.7 — EXPLICIT EVENT SCHEMAS
# Real-Time Emergency Response & Ambulance Intelligence Platform
# ============================================================
#
# Source of truth:
# Phase 1 / Phase 2 event contracts and data dictionary.
#
# These schemas define the structure of the four approved
# Kafka event streams.
#
# JSON parsing is intentionally NOT performed here.
# That belongs to P6.8.
# ============================================================


# ============================================================
# 1. AMBULANCE TELEMETRY
# Kafka topic:
# ambulance-telemetry
#
# Kafka key:
# ambulance_id
# ============================================================

TelemetryEventSchema = StructType([
    StructField("event_id", StringType(), nullable=False),
    StructField("event_timestamp", TimestampType(), nullable=False),
    StructField("ambulance_id", StringType(), nullable=False),
    StructField("latitude", DoubleType(), nullable=False),
    StructField("longitude", DoubleType(), nullable=False),
    StructField("speed_kmh", DoubleType(), nullable=False),
    StructField("heading", DoubleType(), nullable=False),
    StructField("fuel_level_pct", DoubleType(), nullable=False),
    StructField("engine_temperature_c", DoubleType(), nullable=False),
    StructField("battery_voltage", DoubleType(), nullable=False),
    StructField("status", StringType(), nullable=False),
])


# ============================================================
# 2. EMERGENCY EVENT
# Kafka topic:
# emergency-events
#
# Kafka key:
# incident_id
# ============================================================

EmergencyEventSchema = StructType([
    StructField("event_id", StringType(), nullable=False),
    StructField("event_timestamp", TimestampType(), nullable=False),
    StructField("incident_id", StringType(), nullable=False),
    StructField("incident_type", StringType(), nullable=False),
    StructField("severity", StringType(), nullable=False),
    StructField("latitude", DoubleType(), nullable=False),
    StructField("longitude", DoubleType(), nullable=False),
    StructField("zone_id", StringType(), nullable=False),
    StructField("status", StringType(), nullable=False),
])


# ============================================================
# 3. DISPATCH EVENT
# Kafka topic:
# dispatch-events
#
# Kafka key:
# incident_id
# ============================================================

DispatchEventSchema = StructType([
    StructField("event_id", StringType(), nullable=False),
    StructField("event_timestamp", TimestampType(), nullable=False),
    StructField("incident_id", StringType(), nullable=False),
    StructField("ambulance_id", StringType(), nullable=False),
    StructField("event_type", StringType(), nullable=False),
    StructField("priority", StringType(), nullable=False),
    StructField("dispatch_center_id", StringType(), nullable=False),
])


# ============================================================
# 4. HOSPITAL CAPACITY
# Kafka topic:
# hospital-capacity
#
# Kafka key:
# hospital_id
# ============================================================

HospitalCapacityEventSchema = StructType([
    StructField("event_id", StringType(), nullable=False),
    StructField("event_timestamp", TimestampType(), nullable=False),
    StructField("hospital_id", StringType(), nullable=False),
    StructField("emergency_beds_total", IntegerType(), nullable=False),
    StructField("emergency_beds_available", IntegerType(), nullable=False),
    StructField("icu_beds_total", IntegerType(), nullable=False),
    StructField("icu_beds_available", IntegerType(), nullable=False),
    StructField("status", StringType(), nullable=False),
])
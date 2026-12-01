from pyspark.sql import SparkSession

from spark.schemas.event_schemas import (
    TelemetryEventSchema,
    EmergencyEventSchema,
    DispatchEventSchema,
    HospitalCapacityEventSchema,
)


def validate_schema(name, schema, expected_fields):
    actual_fields = [field.name for field in schema.fields]

    assert actual_fields == expected_fields, (
        f"{name} field mismatch.\n"
        f"Expected: {expected_fields}\n"
        f"Actual:   {actual_fields}"
    )

    print(f"\n{name}")
    print("-" * len(name))
    print(schema.simpleString())


def main():

    spark = (
        SparkSession.builder
        .appName("P67-Explicit-Event-Schemas")
        .master("local[2]")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    print("============================================")
    print("P6.7 — Explicit Event Schema Validation")
    print("============================================")

    expected_telemetry = [
        "event_id",
        "event_timestamp",
        "ambulance_id",
        "latitude",
        "longitude",
        "speed_kmh",
        "heading",
        "fuel_level_pct",
        "engine_temperature_c",
        "battery_voltage",
        "status",
    ]

    expected_emergency = [
        "event_id",
        "event_timestamp",
        "incident_id",
        "incident_type",
        "severity",
        "latitude",
        "longitude",
        "zone_id",
        "status",
    ]

    expected_dispatch = [
        "event_id",
        "event_timestamp",
        "incident_id",
        "ambulance_id",
        "event_type",
        "priority",
        "dispatch_center_id",
    ]

    expected_hospital = [
        "event_id",
        "event_timestamp",
        "hospital_id",
        "emergency_beds_total",
        "emergency_beds_available",
        "icu_beds_total",
        "icu_beds_available",
        "status",
    ]

    # --------------------------------------------------------
    # Validate field structure
    # --------------------------------------------------------

    validate_schema(
        "TelemetryEventSchema",
        TelemetryEventSchema,
        expected_telemetry,
    )

    validate_schema(
        "EmergencyEventSchema",
        EmergencyEventSchema,
        expected_emergency,
    )

    validate_schema(
        "DispatchEventSchema",
        DispatchEventSchema,
        expected_dispatch,
    )

    validate_schema(
        "HospitalCapacityEventSchema",
        HospitalCapacityEventSchema,
        expected_hospital,
    )

    # --------------------------------------------------------
    # Validate Spark data types
    # --------------------------------------------------------

    assert str(
        TelemetryEventSchema["event_timestamp"].dataType
    ) == "TimestampType()"

    assert str(
        TelemetryEventSchema["latitude"].dataType
    ) == "DoubleType()"

    assert str(
        EmergencyEventSchema["latitude"].dataType
    ) == "DoubleType()"

    assert str(
        DispatchEventSchema["priority"].dataType
    ) == "StringType()"

    assert str(
        HospitalCapacityEventSchema["emergency_beds_total"].dataType
    ) == "IntegerType()"

    assert str(
        HospitalCapacityEventSchema["icu_beds_available"].dataType
    ) == "IntegerType()"

    # --------------------------------------------------------
    # Validate non-nullable fields
    # --------------------------------------------------------

    for schema_name, schema in [
        ("TelemetryEventSchema", TelemetryEventSchema),
        ("EmergencyEventSchema", EmergencyEventSchema),
        ("DispatchEventSchema", DispatchEventSchema),
        ("HospitalCapacityEventSchema", HospitalCapacityEventSchema),
    ]:
        for field in schema.fields:
            assert field.nullable is False, (
                f"{schema_name}.{field.name} "
                "must be explicitly non-nullable."
            )

    print()
    print("============================================")
    print("P6.7 VALIDATION PASSED")
    print("============================================")
    print("Four explicit Spark event schemas validated.")
    print("Field names match the approved event contracts.")
    print("Spark data types match the project data dictionary.")
    print("All event fields are explicitly non-nullable.")
    print()
    print("P6.8 JSON parsing has NOT been implemented.")
    print("============================================")

    spark.stop()


if __name__ == "__main__":
    main()
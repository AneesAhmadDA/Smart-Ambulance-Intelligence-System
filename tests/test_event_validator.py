from simulator.events.event_validator import (
    EventValidator,
    EventValidationError,
)


def test_valid_telemetry():

    event = {
        "event_id": "TEL-000001",
        "event_timestamp": "2026-09-18T10:00:00Z",
        "ambulance_id": "AMB-001",
        "latitude": 34.0121,
        "longitude": 71.5789,
        "speed_kmh": 47.5,
        "heading": 182.0,
        "fuel_level_pct": 68.4,
        "engine_temperature_c": 86.2,
        "battery_voltage": 13.8,
        "status": "EN_ROUTE_TO_SCENE",
    }

    assert EventValidator.validate(
        "ambulance-telemetry",
        event,
    ) is True

    print("Valid telemetry validation passed.")


def test_invalid_fuel():

    event = {
        "event_id": "TEL-000002",
        "event_timestamp": "2026-09-18T10:00:00Z",
        "ambulance_id": "AMB-001",
        "latitude": 34.0121,
        "longitude": 71.5789,
        "speed_kmh": 47.5,
        "heading": 182.0,
        "fuel_level_pct": 150,
        "engine_temperature_c": 86.2,
        "battery_voltage": 13.8,
        "status": "EN_ROUTE_TO_SCENE",
    }

    try:
        EventValidator.validate(
            "ambulance-telemetry",
            event,
        )
    except EventValidationError:
        print("Invalid fuel validation passed.")
    else:
        raise AssertionError(
            "Invalid fuel level was not rejected."
        )


def test_invalid_coordinates():

    event = {
        "event_id": "INC-10001",
        "event_timestamp": "2026-09-18T10:00:00Z",
        "incident_id": "INC-10001",
        "incident_type": "TRAFFIC_ACCIDENT",
        "severity": "HIGH",
        "latitude": 150,
        "longitude": 71.5743,
        "zone_id": "ZONE-03",
        "status": "REPORTED",
    }

    try:
        EventValidator.validate(
            "emergency-events",
            event,
        )
    except EventValidationError:
        print("Invalid coordinate validation passed.")
    else:
        raise AssertionError(
            "Invalid coordinates were not rejected."
        )


def test_invalid_dispatch_priority():

    event = {
        "event_id": "DSP-000001",
        "event_timestamp": "2026-09-18T10:00:00Z",
        "incident_id": "INC-10001",
        "ambulance_id": "AMB-001",
        "event_type": "DISPATCHED",
        "priority": "URGENT",
        "dispatch_center_id": "DC-01",
    }

    try:
        EventValidator.validate(
            "dispatch-events",
            event,
        )
    except EventValidationError:
        print("Invalid dispatch priority validation passed.")
    else:
        raise AssertionError(
            "Invalid dispatch priority was not rejected."
        )


def test_invalid_hospital_capacity():

    event = {
        "event_id": "HOS-000001",
        "event_timestamp": "2026-09-18T10:00:00Z",
        "hospital_id": "HOSP-001",
        "emergency_beds_total": 40,
        "emergency_beds_available": 50,
        "icu_beds_total": 12,
        "icu_beds_available": 5,
        "status": "BUSY",
    }

    try:
        EventValidator.validate(
            "hospital-capacity",
            event,
        )
    except EventValidationError:
        print("Invalid hospital capacity validation passed.")
    else:
        raise AssertionError(
            "Invalid hospital capacity was not rejected."
        )


def test_missing_required_field():

    event = {
        "event_id": "TEL-000003",
        "event_timestamp": "2026-09-18T10:00:00Z",
        "ambulance_id": "AMB-001",
        "latitude": 34.0121,
        "longitude": 71.5789,
        "speed_kmh": 47.5,
        "heading": 182.0,
        "fuel_level_pct": 68.4,
        "engine_temperature_c": 86.2,
        "battery_voltage": 13.8,
    }

    try:
        EventValidator.validate(
            "ambulance-telemetry",
            event,
        )
    except EventValidationError:
        print("Missing field validation passed.")
    else:
        raise AssertionError(
            "Missing required field was not rejected."
        )


def test_invalid_event_type():

    event = {}

    try:
        EventValidator.validate(
            "unknown-event",
            event,
        )
    except EventValidationError:
        print("Invalid event type validation passed.")
    else:
        raise AssertionError(
            "Invalid event type was not rejected."
        )


def test_invalid_timestamp():

    event = {
        "event_id": "INC-10002",
        "event_timestamp": "not-a-timestamp",
        "incident_id": "INC-10002",
        "incident_type": "MEDICAL_EMERGENCY",
        "severity": "MEDIUM",
        "latitude": 34.0121,
        "longitude": 71.5789,
        "zone_id": "ZONE-01",
        "status": "REPORTED",
    }

    try:
        EventValidator.validate(
            "emergency-events",
            event,
        )
    except EventValidationError:
        print("Invalid timestamp validation passed.")
    else:
        raise AssertionError(
            "Invalid timestamp was not rejected."
        )


def run_tests():

    test_valid_telemetry()
    test_invalid_fuel()
    test_invalid_coordinates()
    test_invalid_dispatch_priority()
    test_invalid_hospital_capacity()
    test_missing_required_field()
    test_invalid_event_type()
    test_invalid_timestamp()

    print()
    print("Event Validator validation passed.")


if __name__ == "__main__":
    run_tests()
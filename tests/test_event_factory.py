import json

from simulator.events.event_factory import EventFactory
from simulator.events.event_validator import EventValidationError
from simulator.generators.dispatch_generator import DispatchEvent


def test_dictionary_event():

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

    result = EventFactory.create_event(
        "ambulance-telemetry",
        event,
    )

    assert isinstance(result, dict)
    assert result["event_id"] == "TEL-000001"

    print("Dictionary event factory validation passed.")


def test_dataclass_event():

    event = DispatchEvent(
        event_id="DSP-000001",
        event_timestamp="2026-09-18T10:00:00Z",
        incident_id="INC-10001",
        ambulance_id="AMB-001",
        event_type="DISPATCHED",
        priority="HIGH",
        dispatch_center_id="DC-01",
    )

    result = EventFactory.create_event(
        "dispatch-events",
        event,
    )

    assert isinstance(result, dict)
    assert result["event_id"] == "DSP-000001"
    assert result["ambulance_id"] == "AMB-001"

    print("Dataclass event factory validation passed.")


def test_invalid_event_is_rejected():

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
        EventFactory.create_event(
            "ambulance-telemetry",
            event,
        )
    except EventValidationError:
        print("Invalid event rejection passed.")
    else:
        raise AssertionError(
            "Invalid event was not rejected."
        )


def test_json_serialization():

    event = {
        "event_id": "INC-10001",
        "event_timestamp": "2026-09-18T10:00:00Z",
        "incident_id": "INC-10001",
        "incident_type": "TRAFFIC_ACCIDENT",
        "severity": "HIGH",
        "latitude": 34.0102,
        "longitude": 71.5743,
        "zone_id": "ZONE-03",
        "status": "REPORTED",
    }

    result = EventFactory.create_event(
        "emergency-events",
        event,
    )

    json_event = json.dumps(result)

    assert isinstance(json_event, str)

    restored_event = json.loads(json_event)

    assert restored_event["event_id"] == "INC-10001"

    print("JSON serialization validation passed.")


def test_original_dictionary_is_not_modified():

    event = {
        "event_id": "HOS-000001",
        "event_timestamp": "2026-09-18T10:00:00Z",
        "hospital_id": "HOSP-001",
        "emergency_beds_total": 40,
        "emergency_beds_available": 35,
        "icu_beds_total": 12,
        "icu_beds_available": 8,
        "status": "BUSY",
    }

    original_event = event.copy()

    result = EventFactory.create_event(
        "hospital-capacity",
        event,
    )

    assert event == original_event
    assert result == original_event

    print("Original event immutability validation passed.")


def test_unsupported_object_is_rejected():

    invalid_event = "this is not an event"

    try:
        EventFactory.create_event(
            "ambulance-telemetry",
            invalid_event,
        )
    except TypeError:
        print("Unsupported event type validation passed.")
    else:
        raise AssertionError(
            "Unsupported event object was not rejected."
        )


def run_tests():

    test_dictionary_event()
    test_dataclass_event()
    test_invalid_event_is_rejected()
    test_json_serialization()
    test_original_dictionary_is_not_modified()
    test_unsupported_object_is_rejected()

    print()
    print("Event Factory validation passed.")


if __name__ == "__main__":
    run_tests()
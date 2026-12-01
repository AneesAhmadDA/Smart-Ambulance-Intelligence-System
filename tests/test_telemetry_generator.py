from simulator.generators.telemetry_generator import (
    TelemetryGenerator,
)
from simulator.models.ambulance import create_ambulances
from simulator.models.dispatch_center import (
    create_dispatch_centers,
)
from simulator.models.zone import create_zones


# ---------------------------------------------------------
# Setup
# ---------------------------------------------------------

zones = create_zones()

dispatch_centers = create_dispatch_centers(
    zones
)

ambulances = create_ambulances(
    fleet_size=10,
    dispatch_centers=dispatch_centers,
    random_seed=42,
)

generator = TelemetryGenerator(
    random_seed=42
)


# ---------------------------------------------------------
# Test 1: Generate telemetry
# ---------------------------------------------------------

ambulance = ambulances[0]

telemetry = generator.generate_telemetry(
    ambulance=ambulance,
    event_timestamp="2026-09-17T17:30:00Z",
)

print("Generated Telemetry:")
print(telemetry)


# ---------------------------------------------------------
# Test 2: Required fields
# ---------------------------------------------------------

required_fields = {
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
}

assert set(telemetry.keys()) == required_fields

print("\nRequired telemetry fields validation passed.")


# ---------------------------------------------------------
# Test 3: Event ID
# ---------------------------------------------------------

assert telemetry["event_id"] == "TEL-000001"

print("Telemetry event ID validation passed.")


# ---------------------------------------------------------
# Test 4: Timestamp
# ---------------------------------------------------------

assert (
    telemetry["event_timestamp"]
    == "2026-09-17T17:30:00Z"
)

print("Telemetry timestamp validation passed.")


# ---------------------------------------------------------
# Test 5: Ambulance identity
# ---------------------------------------------------------

assert (
    telemetry["ambulance_id"]
    == ambulance.ambulance_id
)

print("Ambulance identity validation passed.")


# ---------------------------------------------------------
# Test 6: GPS
# ---------------------------------------------------------

assert (
    telemetry["latitude"]
    == round(ambulance.latitude, 6)
)

assert (
    telemetry["longitude"]
    == round(ambulance.longitude, 6)
)

assert -90 <= telemetry["latitude"] <= 90

assert -180 <= telemetry["longitude"] <= 180

print("GPS telemetry validation passed.")


# ---------------------------------------------------------
# Test 7: Speed
# ---------------------------------------------------------

assert 0 <= telemetry["speed_kmh"] <= 200

print("Speed validation passed.")


# ---------------------------------------------------------
# Test 8: Heading
# ---------------------------------------------------------

assert 0 <= telemetry["heading"] <= 360

print("Heading validation passed.")


# ---------------------------------------------------------
# Test 9: Fuel
# ---------------------------------------------------------

assert 0 <= telemetry["fuel_level_pct"] <= 100

print("Fuel validation passed.")


# ---------------------------------------------------------
# Test 10: Engine temperature
# ---------------------------------------------------------

assert (
    -50
    <= telemetry["engine_temperature_c"]
    <= 200
)

print("Engine temperature validation passed.")


# ---------------------------------------------------------
# Test 11: Battery voltage
# ---------------------------------------------------------

assert (
    0
    <= telemetry["battery_voltage"]
    <= 20
)

print("Battery voltage validation passed.")


# ---------------------------------------------------------
# Test 12: Status consistency
# ---------------------------------------------------------

assert (
    telemetry["status"]
    == ambulance.status
)

print("Status consistency validation passed.")


# ---------------------------------------------------------
# Test 13: Multiple telemetry events
# ---------------------------------------------------------

events = []

for index in range(100):

    event = generator.generate_telemetry(
        ambulance=ambulance,
        event_timestamp=(
            f"2026-09-17T17:30:"
            f"{index:02d}Z"
        ),
    )

    events.append(event)

assert len(events) == 100

print("Multiple telemetry generation passed.")


# ---------------------------------------------------------
# Test 14: Unique telemetry IDs
# ---------------------------------------------------------

event_ids = [
    event["event_id"]
    for event in events
]

assert len(event_ids) == len(
    set(event_ids)
)

print("Telemetry event ID uniqueness passed.")


# ---------------------------------------------------------
# Test 15: AVAILABLE ambulance speed
# ---------------------------------------------------------

available_ambulance = ambulances[1]

available_ambulance.status = "AVAILABLE"

available_telemetry = (
    generator.generate_telemetry(
        available_ambulance,
        event_timestamp="2026-09-17T18:00:00Z",
    )
)

assert available_telemetry["speed_kmh"] == 0.0

print(
    "AVAILABLE ambulance speed validation passed."
)


# ---------------------------------------------------------
# Test 16: OUT_OF_SERVICE telemetry
# ---------------------------------------------------------

out_of_service_ambulance = ambulances[2]

out_of_service_ambulance.status = (
    "OUT_OF_SERVICE"
)

out_of_service_telemetry = (
    generator.generate_telemetry(
        out_of_service_ambulance,
        event_timestamp="2026-09-17T18:01:00Z",
    )
)

assert (
    out_of_service_telemetry["speed_kmh"]
    == 0.0
)

assert (
    out_of_service_telemetry["fuel_level_pct"]
    == 0.0
)

assert (
    out_of_service_telemetry["battery_voltage"]
    == 0.0
)

print(
    "OUT_OF_SERVICE telemetry validation passed."
)


# ---------------------------------------------------------
# Final result
# ---------------------------------------------------------

print(
    "\nTelemetry Generator validation passed."
)
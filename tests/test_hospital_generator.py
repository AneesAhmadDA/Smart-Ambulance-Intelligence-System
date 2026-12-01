from simulator.generators.hospital_generator import (
    HospitalCapacityGenerator,
)
from simulator.models.hospital import create_hospitals
from simulator.models.zone import create_zones


# ---------------------------------------------------------
# Setup
# ---------------------------------------------------------

zones = create_zones()

hospitals = create_hospitals(
    zones
)

generator = HospitalCapacityGenerator(
    random_seed=42
)


# ---------------------------------------------------------
# Test 1: Hospital creation
# ---------------------------------------------------------

hospital = hospitals[0]

print("Initial Hospital:")
print(hospital)

assert (
    hospital.emergency_beds_available
    == hospital.emergency_beds_total
)

assert (
    hospital.icu_beds_available
    == hospital.icu_beds_total
)

assert hospital.status == "NORMAL"

print("\nInitial hospital capacity validation passed.")


# ---------------------------------------------------------
# Test 2: Generate capacity event
# ---------------------------------------------------------

event = generator.update_capacity(
    hospital= hospital,
    event_timestamp="2026-09-17T18:00:00Z",
)

print("\nGenerated Capacity Event:")
print(event)

assert event["event_id"] == "HOS-000001"

assert (
    event["hospital_id"]
    == hospital.hospital_id
)

assert (
    event["event_timestamp"]
    == "2026-09-17T18:00:00Z"
)

print("Capacity event creation passed.")


# ---------------------------------------------------------
# Test 3: Required fields
# ---------------------------------------------------------

required_fields = {
    "event_id",
    "event_timestamp",
    "hospital_id",
    "emergency_beds_total",
    "emergency_beds_available",
    "icu_beds_total",
    "icu_beds_available",
    "status",
}

assert set(event.keys()) == required_fields

print("Required capacity fields validation passed.")


# ---------------------------------------------------------
# Test 4: Capacity bounds
# ---------------------------------------------------------

assert (
    0
    <= event["emergency_beds_available"]
    <= event["emergency_beds_total"]
)

assert (
    0
    <= event["icu_beds_available"]
    <= event["icu_beds_total"]
)

print("Bed capacity bounds validation passed.")


# ---------------------------------------------------------
# Test 5: Valid status
# ---------------------------------------------------------

assert event["status"] in (
    "NORMAL",
    "BUSY",
    "HIGH_LOAD",
    "CRITICAL",
)

print("Hospital status validation passed.")


# ---------------------------------------------------------
# Test 6: Multiple updates
# ---------------------------------------------------------

events = []

for index in range(100):

    events.append(
        generator.update_capacity(
            hospital=hospital,
            event_timestamp=(
                f"2026-09-17T18:"
                f"{index // 60:02d}:"
                f"{index % 60:02d}Z"
            ),
        )
    )

assert len(events) == 100

print("Multiple capacity updates passed.")


# ---------------------------------------------------------
# Test 7: Unique event IDs
# ---------------------------------------------------------

event_ids = [
    event["event_id"]
    for event in events
]

assert len(event_ids) == len(
    set(event_ids)
)

print("Capacity event ID uniqueness passed.")


# ---------------------------------------------------------
# Test 8: Capacity remains valid
# ---------------------------------------------------------

for event in events:

    assert (
        0
        <= event["emergency_beds_available"]
        <= event["emergency_beds_total"]
    )

    assert (
        0
        <= event["icu_beds_available"]
        <= event["icu_beds_total"]
    )

print("Repeated capacity bounds validation passed.")


# ---------------------------------------------------------
# Test 9: Status reflects capacity
# ---------------------------------------------------------

hospital.emergency_beds_available = (
    hospital.emergency_beds_total
)

hospital.icu_beds_available = (
    hospital.icu_beds_total
)

hospital.status = generator._calculate_status(
    hospital
)

assert hospital.status == "NORMAL"

hospital.emergency_beds_available = 0

hospital.status = generator._calculate_status(
    hospital
)

assert hospital.status == "CRITICAL"

print("Dynamic hospital status calculation passed.")


# ---------------------------------------------------------
# Test 10: Different hospitals
# ---------------------------------------------------------

for hospital in hospitals:

    event = generator.update_capacity(
        hospital=hospital,
        event_timestamp="2026-09-17T19:00:00Z",
    )

    assert (
        event["hospital_id"]
        == hospital.hospital_id
    )

    assert (
        0
        <= event["emergency_beds_available"]
        <= event["emergency_beds_total"]
    )

    assert (
        0
        <= event["icu_beds_available"]
        <= event["icu_beds_total"]
    )

print("Multi-hospital capacity validation passed.")


# ---------------------------------------------------------
# Final result
# ---------------------------------------------------------

print(
    "\nHospital Capacity Generator validation passed."
)
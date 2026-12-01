from simulator.config.simulation_config import SimulationConfig
from simulator.generators.emergency_generator import (
    EmergencyGenerator,
)
from simulator.models.incident import (
    INCIDENT_SEVERITIES,
    INCIDENT_STATUSES,
    INCIDENT_TYPES,
)
from simulator.models.zone import create_zones


# ---------------------------------------------------------
# Setup
# ---------------------------------------------------------

zones = create_zones()

config = SimulationConfig()

generator = EmergencyGenerator(
    zones=zones,
    config=config,
)


# ---------------------------------------------------------
# Test 1: Generate one incident
# ---------------------------------------------------------

incident = generator.generate_incident()

print("Generated Incident:")
print(incident)

assert incident.incident_id.startswith("INC-")

assert incident.incident_type in INCIDENT_TYPES

assert incident.severity in INCIDENT_SEVERITIES

assert incident.status == "REPORTED"

assert incident.zone_id in {
    zone.zone_id
    for zone in zones
}

assert -90 <= incident.latitude <= 90
assert -180 <= incident.longitude <= 180

print("\nSingle incident generation passed.")


# ---------------------------------------------------------
# Test 2: Generate multiple incidents
# ---------------------------------------------------------

incidents = generator.generate_incidents(100)

print("\nGenerated incidents:", len(incidents))

assert len(incidents) == 100

print("Multiple incident generation passed.")


# ---------------------------------------------------------
# Test 3: Unique incident IDs
# ---------------------------------------------------------

incident_ids = [
    incident.incident_id
    for incident in incidents
]

assert len(incident_ids) == len(
    set(incident_ids)
)

print("Incident ID uniqueness passed.")


# ---------------------------------------------------------
# Test 4: Valid incident types
# ---------------------------------------------------------

assert all(
    incident.incident_type in INCIDENT_TYPES
    for incident in incidents
)

print("Incident type validation passed.")


# ---------------------------------------------------------
# Test 5: Valid severity values
# ---------------------------------------------------------

assert all(
    incident.severity in INCIDENT_SEVERITIES
    for incident in incidents
)

print("Severity validation passed.")


# ---------------------------------------------------------
# Test 6: All incidents start as REPORTED
# ---------------------------------------------------------

assert all(
    incident.status == "REPORTED"
    for incident in incidents
)

print("Initial incident status validation passed.")


# ---------------------------------------------------------
# Test 7: Valid zones
# ---------------------------------------------------------

zone_ids = {
    zone.zone_id
    for zone in zones
}

assert all(
    incident.zone_id in zone_ids
    for incident in incidents
)

print("Zone assignment validation passed.")


# ---------------------------------------------------------
# Test 8: Geographic coordinates
# ---------------------------------------------------------

assert all(
    -90 <= incident.latitude <= 90
    and -180 <= incident.longitude <= 180
    for incident in incidents
)

print("Geographic coordinate validation passed.")


# ---------------------------------------------------------
# Test 9: Reproducibility
# ---------------------------------------------------------

generator_1 = EmergencyGenerator(
    zones=zones,
    config=config,
)

generator_2 = EmergencyGenerator(
    zones=zones,
    config=config,
)

sequence_1 = generator_1.generate_incidents(10)
sequence_2 = generator_2.generate_incidents(10)

for first, second in zip(sequence_1, sequence_2):

    assert first == second

print("Random-seed reproducibility passed.")


# ---------------------------------------------------------
# Test 10: Configurable generation count
# ---------------------------------------------------------

small_batch = generator.generate_incidents(5)

large_batch = generator.generate_incidents(500)

assert len(small_batch) == 5
assert len(large_batch) == 500

print("Configurable generation count passed.")


# ---------------------------------------------------------
# Final result
# ---------------------------------------------------------

print("\nEmergency Generator validation passed.")
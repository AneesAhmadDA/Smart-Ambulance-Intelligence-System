from simulator.models.zone import create_zones
from simulator.models.incident import (
    create_incident,
    INCIDENT_TYPES,
    INCIDENT_SEVERITIES,
    INCIDENT_STATUSES,
)


# Create zones
zones = create_zones()


# Create a valid incident
incident = create_incident(
    incident_id="INC-10001",
    incident_type="TRAFFIC_ACCIDENT",
    severity="HIGH",
    latitude=34.0102,
    longitude=71.5743,
    zone_id="ZONE-03",
    zones=zones,
)


print("Created Incident:")
print(incident)


# Basic validation
assert incident.incident_id == "INC-10001"
assert incident.incident_type in INCIDENT_TYPES
assert incident.severity in INCIDENT_SEVERITIES
assert incident.status == "REPORTED"

assert -90 <= incident.latitude <= 90
assert -180 <= incident.longitude <= 180

zone_ids = {zone.zone_id for zone in zones}
assert incident.zone_id in zone_ids


# Test all incident types
for index, incident_type in enumerate(INCIDENT_TYPES, start=1):

    test_incident = create_incident(
        incident_id=f"INC-{10000 + index}",
        incident_type=incident_type,
        severity="MEDIUM",
        latitude=34.0100,
        longitude=71.5750,
        zone_id="ZONE-01",
        zones=zones,
    )

    assert test_incident.incident_type == incident_type


# Test all severity levels
for severity in INCIDENT_SEVERITIES:

    test_incident = create_incident(
        incident_id=f"INC-SEV-{severity}",
        incident_type="MEDICAL_EMERGENCY",
        severity=severity,
        latitude=34.0100,
        longitude=71.5750,
        zone_id="ZONE-01",
        zones=zones,
    )

    assert test_incident.severity == severity


# Test invalid incident type
try:
    create_incident(
        incident_id="INC-INVALID-01",
        incident_type="INVALID_TYPE",
        severity="HIGH",
        latitude=34.0100,
        longitude=71.5750,
        zone_id="ZONE-01",
        zones=zones,
    )

    raise AssertionError("Invalid incident type was not rejected.")

except ValueError:
    print("Invalid incident type validation passed.")


# Test invalid severity
try:
    create_incident(
        incident_id="INC-INVALID-02",
        incident_type="MEDICAL_EMERGENCY",
        severity="INVALID_SEVERITY",
        latitude=34.0100,
        longitude=71.5750,
        zone_id="ZONE-01",
        zones=zones,
    )

    raise AssertionError("Invalid severity was not rejected.")

except ValueError:
    print("Invalid severity validation passed.")


# Test invalid zone
try:
    create_incident(
        incident_id="INC-INVALID-03",
        incident_type="MEDICAL_EMERGENCY",
        severity="HIGH",
        latitude=34.0100,
        longitude=71.5750,
        zone_id="ZONE-99",
        zones=zones,
    )

    raise AssertionError("Invalid zone was not rejected.")

except ValueError:
    print("Invalid zone validation passed.")


print("\nIncident model validation passed.")
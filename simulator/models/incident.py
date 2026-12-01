from dataclasses import dataclass

from simulator.models.zone import Zone


INCIDENT_TYPES = (
    "TRAFFIC_ACCIDENT",
    "CARDIAC_EMERGENCY",
    "FIRE_INJURY",
    "MEDICAL_EMERGENCY",
    "INDUSTRIAL_ACCIDENT",
    "OTHER",
)


INCIDENT_SEVERITIES = (
    "LOW",
    "MEDIUM",
    "HIGH",
    "CRITICAL",
)


INCIDENT_STATUSES = (
    "REPORTED",
    "DISPATCHED",
    "AMBULANCE_EN_ROUTE",
    "AMBULANCE_ARRIVED",
    "PATIENT_TRANSPORT",
    "HOSPITAL_ARRIVED",
    "CLOSED",
)


@dataclass
class Incident:
    """
    Represents a synthetic emergency incident within the simulation.

    Incident operational data is synthetic, while the geographical
    coordinates are positioned within the simulated Peshawar geography.
    """

    incident_id: str
    incident_type: str
    severity: str
    latitude: float
    longitude: float
    zone_id: str
    status: str


def create_incident(
    incident_id: str,
    incident_type: str,
    severity: str,
    latitude: float,
    longitude: float,
    zone_id: str,
    zones: list[Zone],
    status: str = "REPORTED",
) -> Incident:
    """
    Create and validate a single synthetic emergency incident.

    Args:
        incident_id: Unique identifier for the incident.
        incident_type: Type of emergency.
        severity: Incident severity.
        latitude: Incident latitude.
        longitude: Incident longitude.
        zone_id: Zone where the incident occurred.
        zones: Available city zones.
        status: Current incident lifecycle status.

    Returns:
        A validated Incident object.
    """

    if not incident_id:
        raise ValueError("incident_id cannot be empty.")

    if incident_type not in INCIDENT_TYPES:
        raise ValueError(
            f"Invalid incident_type '{incident_type}'. "
            f"Expected one of: {INCIDENT_TYPES}"
        )

    if severity not in INCIDENT_SEVERITIES:
        raise ValueError(
            f"Invalid severity '{severity}'. "
            f"Expected one of: {INCIDENT_SEVERITIES}"
        )

    if status not in INCIDENT_STATUSES:
        raise ValueError(
            f"Invalid incident status '{status}'. "
            f"Expected one of: {INCIDENT_STATUSES}"
        )

    if not -90 <= latitude <= 90:
        raise ValueError(
            f"Invalid latitude '{latitude}'. "
            "Latitude must be between -90 and 90."
        )

    if not -180 <= longitude <= 180:
        raise ValueError(
            f"Invalid longitude '{longitude}'. "
            "Longitude must be between -180 and 180."
        )

    zone_ids = {zone.zone_id for zone in zones}

    if zone_id not in zone_ids:
        raise ValueError(
            f"Unknown zone_id '{zone_id}'."
        )

    return Incident(
        incident_id=incident_id,
        incident_type=incident_type,
        severity=severity,
        latitude=latitude,
        longitude=longitude,
        zone_id=zone_id,
        status=status,
    )
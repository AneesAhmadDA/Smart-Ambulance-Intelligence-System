from dataclasses import dataclass

from simulator.models.zone import Zone


@dataclass
class Hospital:
    """
    Represents a synthetic hospital within the simulated city.
    """

    hospital_id: str
    hospital_name: str
    latitude: float
    longitude: float
    zone_id: str
    emergency_beds_total: int
    icu_beds_total: int
    emergency_beds_available: int
    icu_beds_available: int
    status: str


def create_hospitals(zones: list[Zone]) -> list[Hospital]:
    """
    Create 20 synthetic hospitals distributed across the six city zones.

    Hospital locations are synthetic geographical points positioned
    around the corresponding zone centers.
    """

    zone_lookup = {zone.zone_id: zone for zone in zones}

    hospital_definitions = [
        # ZONE-01 — Central Zone
        (
            "HOSP-001",
            "Central Medical Center",
            "ZONE-01",
            34.0171,
            71.5772,
            40,
            12,
        ),
        (
            "HOSP-002",
            "Central Emergency Hospital",
            "ZONE-01",
            34.0128,
            71.5719,
            35,
            10,
        ),
        (
            "HOSP-003",
            "City Care Hospital",
            "ZONE-01",
            34.0185,
            71.5738,
            45,
            15,
        ),
        (
            "HOSP-004",
            "Metropolitan Trauma Center",
            "ZONE-01",
            34.0139,
            71.5791,
            30,
            8,
        ),

        # ZONE-02 — North Zone
        (
            "HOSP-005",
            "North Medical Center",
            "ZONE-02",
            34.0372,
            71.5768,
            35,
            10,
        ),
        (
            "HOSP-006",
            "North Emergency Hospital",
            "ZONE-02",
            34.0328,
            71.5724,
            30,
            8,
        ),
        (
            "HOSP-007",
            "Northern Care Institute",
            "ZONE-02",
            34.0361,
            71.5798,
            45,
            12,
        ),

        # ZONE-03 — South Zone
        (
            "HOSP-008",
            "South Medical Center",
            "ZONE-03",
            33.9971,
            71.5771,
            30,
            8,
        ),
        (
            "HOSP-009",
            "South Emergency Hospital",
            "ZONE-03",
            33.9928,
            71.5729,
            40,
            12,
        ),
        (
            "HOSP-010",
            "Southern Trauma Institute",
            "ZONE-03",
            33.9962,
            71.5796,
            25,
            7,
        ),

        # ZONE-04 — East Zone
        (
            "HOSP-011",
            "East Medical Center",
            "ZONE-04",
            34.0172,
            71.6028,
            40,
            12,
        ),
        (
            "HOSP-012",
            "East Emergency Hospital",
            "ZONE-04",
            34.0129,
            71.5976,
            35,
            10,
        ),
        (
            "HOSP-013",
            "Eastern Care Hospital",
            "ZONE-04",
            34.0181,
            71.6042,
            45,
            15,
        ),
        (
            "HOSP-014",
            "Eastside Trauma Center",
            "ZONE-04",
            34.0138,
            71.6014,
            30,
            8,
        ),

        # ZONE-05 — West Zone
        (
            "HOSP-015",
            "West Medical Center",
            "ZONE-05",
            34.0170,
            71.5522,
            35,
            10,
        ),
        (
            "HOSP-016",
            "West Emergency Hospital",
            "ZONE-05",
            34.0127,
            71.5478,
            30,
            8,
        ),
        (
            "HOSP-017",
            "Western Care Institute",
            "ZONE-05",
            34.0182,
            71.5489,
            40,
            12,
        ),

        # ZONE-06 — Industrial Zone
        (
            "HOSP-018",
            "Industrial Trauma Center",
            "ZONE-06",
            33.9972,
            71.6027,
            45,
            15,
        ),
        (
            "HOSP-019",
            "Industrial Emergency Hospital",
            "ZONE-06",
            33.9929,
            71.5978,
            35,
            10,
        ),
        (
            "HOSP-020",
            "Industrial Medical Center",
            "ZONE-06",
            33.9961,
            71.6041,
            30,
            8,
        ),
    ]

    hospitals = []

    for (
        hospital_id,
        hospital_name,
        zone_id,
        latitude,
        longitude,
        emergency_beds_total,
        icu_beds_total,
    ) in hospital_definitions:

        if zone_id not in zone_lookup:
            raise ValueError(
                f"Unknown zone_id '{zone_id}' for hospital '{hospital_id}'"
            )

        hospitals.append(
            Hospital(
                hospital_id=hospital_id,
                hospital_name=hospital_name,
                latitude=latitude,
                longitude=longitude,
                zone_id=zone_id,
                emergency_beds_total=emergency_beds_total,
                icu_beds_total=icu_beds_total,
                emergency_beds_available=emergency_beds_total,
                icu_beds_available=icu_beds_total,
                status="NORMAL",
            )
        )

    return hospitals

from dataclasses import dataclass

from simulator.models.zone import Zone


@dataclass
class DispatchCenter:
    """
    Represents a synthetic ambulance dispatch center/station
    within the simulated city.
    """

    dispatch_center_id: str
    dispatch_center_name: str
    latitude: float
    longitude: float
    zone_id: str


def create_dispatch_centers(zones: list[Zone]) -> list[DispatchCenter]:
    """
    Create one synthetic dispatch center for each city zone.

    Dispatch center coordinates are positioned near the corresponding
    zone center. All operational data is synthetic.
    """

    zone_lookup = {zone.zone_id: zone for zone in zones}

    dispatch_center_definitions = [
        ("DC-01", "Central Dispatch Center", "ZONE-01", 34.0142, 71.5762),
        ("DC-02", "North Dispatch Center", "ZONE-02", 34.0345, 71.5761),
        ("DC-03", "South Dispatch Center", "ZONE-03", 33.9945, 71.5760),
        ("DC-04", "East Dispatch Center", "ZONE-04", 34.0148, 71.6010),
        ("DC-05", "West Dispatch Center", "ZONE-05", 34.0147, 71.5510),
        ("DC-06", "Industrial Dispatch Center", "ZONE-06", 33.9952, 71.6012),
    ]

    dispatch_centers = []

    for (
        dispatch_center_id,
        dispatch_center_name,
        zone_id,
        latitude,
        longitude,
    ) in dispatch_center_definitions:

        if zone_id not in zone_lookup:
            raise ValueError(
                f"Unknown zone_id '{zone_id}' for dispatch center "
                f"'{dispatch_center_id}'"
            )

        dispatch_centers.append(
            DispatchCenter(
                dispatch_center_id=dispatch_center_id,
                dispatch_center_name=dispatch_center_name,
                latitude=latitude,
                longitude=longitude,
                zone_id=zone_id,
            )
        )

    return dispatch_centers
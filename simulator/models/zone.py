from dataclasses import dataclass


@dataclass
class Zone:
    """
    Represents a geographical zone within the simulated city.
    """

    zone_id: str
    zone_name: str
    latitude_center: float
    longitude_center: float


def create_zones() -> list[Zone]:
    """
    Create the six synthetic operational zones used by the simulator.

    The coordinates represent geographical reference points for the
    simulated city. Operational data such as incidents, ambulances,
    and hospitals remain completely synthetic.
    """

    return [
        Zone(
            zone_id="ZONE-01",
            zone_name="Central Zone",
            latitude_center=34.0150,
            longitude_center=71.5750,
        ),
        Zone(
            zone_id="ZONE-02",
            zone_name="North Zone",
            latitude_center=34.0350,
            longitude_center=71.5750,
        ),
        Zone(
            zone_id="ZONE-03",
            zone_name="South Zone",
            latitude_center=33.9950,
            longitude_center=71.5750,
        ),
        Zone(
            zone_id="ZONE-04",
            zone_name="East Zone",
            latitude_center=34.0150,
            longitude_center=71.6000,
        ),
        Zone(
            zone_id="ZONE-05",
            zone_name="West Zone",
            latitude_center=34.0150,
            longitude_center=71.5500,
        ),
        Zone(
            zone_id="ZONE-06",
            zone_name="Industrial Zone",
            latitude_center=33.9950,
            longitude_center=71.6000,
        ),
    ]
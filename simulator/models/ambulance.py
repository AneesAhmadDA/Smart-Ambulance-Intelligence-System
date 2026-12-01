from dataclasses import dataclass
from datetime import date, timedelta
import random

from simulator.config.constants import AMBULANCE_STATUSES
from simulator.models.dispatch_center import DispatchCenter


AMBULANCE_TYPES = (
    "BASIC",
    "ADVANCED",
)


@dataclass
class Ambulance:
    """
    Represents a synthetic ambulance within the simulation.
    """

    ambulance_id: str
    registration_no: str
    ambulance_type: str
    home_station_id: str
    zone_id: str
    status: str
    service_start_date: date
    latitude: float
    longitude: float


def create_ambulances(
    fleet_size: int,
    dispatch_centers: list[DispatchCenter],
    random_seed: int = 42,
) -> list[Ambulance]:
    """
    Create a configurable synthetic ambulance fleet.

    Ambulances are distributed across the available dispatch centers.
    Each ambulance initially starts in the AVAILABLE state and is
    positioned near its home dispatch center.

    Args:
        fleet_size: Number of ambulances to create.
        dispatch_centers: Available ambulance home stations.
        random_seed: Seed used for reproducible fleet generation.

    Returns:
        A list of synthetic Ambulance objects.
    """

    if fleet_size <= 0:
        raise ValueError("fleet_size must be greater than zero.")

    if not dispatch_centers:
        raise ValueError("At least one dispatch center is required.")

    if "AVAILABLE" not in AMBULANCE_STATUSES:
        raise ValueError(
            "'AVAILABLE' status must exist in AMBULANCE_STATUSES."
        )

    random_generator = random.Random(random_seed)

    ambulances = []

    for index in range(1, fleet_size + 1):

        # Distribute ambulances across dispatch centers
        dispatch_center = dispatch_centers[(index - 1) % len(dispatch_centers)]

        ambulance_id = f"AMB-{index:03d}"
        registration_no = f"AMB-REG-{index:03d}"

        # Alternate between BASIC and ADVANCED ambulance types
        ambulance_type = AMBULANCE_TYPES[(index - 1) % len(AMBULANCE_TYPES)]

        # Generate a synthetic service start date
        service_start_date = date(2023, 1, 1) + timedelta(
            days=random_generator.randint(0, 365 * 3)
        )

        # Place ambulance close to its home dispatch center
        latitude = dispatch_center.latitude + random_generator.uniform(
            -0.0020, 0.0020
        )

        longitude = dispatch_center.longitude + random_generator.uniform(
            -0.0020, 0.0020
        )

        ambulance = Ambulance(
            ambulance_id=ambulance_id,
            registration_no=registration_no,
            ambulance_type=ambulance_type,
            home_station_id=dispatch_center.dispatch_center_id,
            zone_id=dispatch_center.zone_id,
            status="AVAILABLE",
            service_start_date=service_start_date,
            latitude=latitude,
            longitude=longitude,
        )

        ambulances.append(ambulance)

    return ambulances
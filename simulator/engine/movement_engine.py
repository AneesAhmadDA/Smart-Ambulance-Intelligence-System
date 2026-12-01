from simulator.config.simulation_config import SimulationConfig
from simulator.models.ambulance import Ambulance
from simulator.utils.geo_utils import calculate_distance_km


class MovementEngine:
    """
    Controls synthetic ambulance movement between geographic points.

    The movement engine does not generate telemetry and does not
    manage dispatch decisions. Its responsibility is to update the
    ambulance's geographic position toward a target.
    """

    def __init__(
        self,
        config: SimulationConfig,
    ):
        self.config = config

        if self.config.movement_step_km <= 0:
            raise ValueError(
                "movement_step_km must be greater than zero."
            )

        if self.config.arrival_threshold_km <= 0:
            raise ValueError(
                "arrival_threshold_km must be greater than zero."
            )

    def calculate_distance_to_target(
        self,
        ambulance: Ambulance,
        target_latitude: float,
        target_longitude: float,
    ) -> float:
        """
        Calculate the ambulance's distance to a target location.

        Returns:
            Distance in kilometers.
        """

        return calculate_distance_km(
            ambulance.latitude,
            ambulance.longitude,
            target_latitude,
            target_longitude,
        )

    def has_arrived(
        self,
        ambulance: Ambulance,
        target_latitude: float,
        target_longitude: float,
    ) -> bool:
        """
        Determine whether the ambulance has reached the target.
        """

        distance = self.calculate_distance_to_target(
            ambulance,
            target_latitude,
            target_longitude,
        )

        return distance <= self.config.arrival_threshold_km

    def move_toward(
        self,
        ambulance: Ambulance,
        target_latitude: float,
        target_longitude: float,
    ) -> float:
        """
        Move an ambulance one controlled step toward a target.

        The ambulance moves along a straight line in latitude/longitude
        space for this synthetic simulation.

        Returns:
            Remaining distance to the target in kilometers.
        """

        current_latitude = ambulance.latitude
        current_longitude = ambulance.longitude

        distance = self.calculate_distance_to_target(
            ambulance,
            target_latitude,
            target_longitude,
        )

        if distance <= self.config.arrival_threshold_km:
            ambulance.latitude = target_latitude
            ambulance.longitude = target_longitude

            return 0.0

        movement_fraction = min(
            self.config.movement_step_km / distance,
            1.0,
        )

        new_latitude = (
            current_latitude
            + (
                target_latitude - current_latitude
            ) * movement_fraction
        )

        new_longitude = (
            current_longitude
            + (
                target_longitude - current_longitude
            ) * movement_fraction
        )

        ambulance.latitude = new_latitude
        ambulance.longitude = new_longitude

        return self.calculate_distance_to_target(
            ambulance,
            target_latitude,
            target_longitude,
        )
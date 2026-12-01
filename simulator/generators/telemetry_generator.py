import random
from datetime import datetime, timezone

from simulator.models.ambulance import Ambulance


class TelemetryGenerator:
    """
    Generates synthetic telemetry events for ambulances.

    The generator reads the ambulance's current state and geographic
    position. It does not move the ambulance and does not change its
    operational state.
    """

    def __init__(
        self,
        random_seed: int = 42,
    ):
        """
        Initialize the telemetry generator.
        """

        self.random = random.Random(
            random_seed
        )

        self._event_sequence = 0

    def _generate_event_id(self) -> str:
        """
        Generate a unique telemetry event ID.
        """

        self._event_sequence += 1

        return f"TEL-{self._event_sequence:06d}"

    def _generate_speed(
        self,
        ambulance: Ambulance,
    ) -> float:
        """
        Generate synthetic speed based on ambulance status.
        """

        if ambulance.status == "AVAILABLE":
            return 0.0

        if ambulance.status == "AT_HOSPITAL":
            return 0.0

        if ambulance.status == "ARRIVED_AT_SCENE":
            return 0.0

        if ambulance.status == "OUT_OF_SERVICE":
            return 0.0

        return round(
            self.random.uniform(
                30.0,
                80.0,
            ),
            1,
        )

    def _generate_heading(self) -> float:
        """
        Generate a synthetic compass heading.

        Returns:
            Heading between 0 and 360 degrees.
        """

        return round(
            self.random.uniform(
                0.0,
                360.0,
            ),
            1,
        )

    def _generate_fuel_level(
        self,
        ambulance: Ambulance,
    ) -> float:
        """
        Generate a synthetic fuel level.

        For this checkpoint, fuel is simulated independently
        for each telemetry event while remaining within valid
        physical bounds.
        """

        if ambulance.status == "OUT_OF_SERVICE":
            return 0.0

        return round(
            self.random.uniform(
                40.0,
                100.0,
            ),
            1,
        )

    def _generate_engine_temperature(
        self,
        ambulance: Ambulance,
    ) -> float:
        """
        Generate a synthetic engine temperature.
        """

        if ambulance.status == "OUT_OF_SERVICE":
            return 25.0

        if ambulance.status == "AVAILABLE":
            return round(
                self.random.uniform(
                    70.0,
                    85.0,
                ),
                1,
            )

        return round(
            self.random.uniform(
                80.0,
                100.0,
            ),
            1,
        )

    def _generate_battery_voltage(
        self,
        ambulance: Ambulance,
    ) -> float:
        """
        Generate a synthetic battery voltage.
        """

        if ambulance.status == "OUT_OF_SERVICE":
            return 0.0

        return round(
            self.random.uniform(
                12.4,
                14.2,
            ),
            1,
        )

    def generate_telemetry(
        self,
        ambulance: Ambulance,
        event_timestamp: str | None = None,
    ) -> dict:
        """
        Generate one telemetry event.

        The ambulance's current GPS position and status are
        included directly in the event.

        Args:
            ambulance: Ambulance being monitored.
            event_timestamp: Optional simulated timestamp.

        Returns:
            Dictionary representing a Kafka-ready telemetry event.
        """

        if event_timestamp is None:
            event_timestamp = (
                datetime.now(
                    timezone.utc
                ).isoformat()
                .replace(
                    "+00:00",
                    "Z",
                )
            )

        return {
            "event_id": self._generate_event_id(),
            "event_timestamp": event_timestamp,
            "ambulance_id": ambulance.ambulance_id,
            "latitude": round(
                ambulance.latitude,
                6,
            ),
            "longitude": round(
                ambulance.longitude,
                6,
            ),
            "speed_kmh": self._generate_speed(
                ambulance
            ),
            "heading": self._generate_heading(),
            "fuel_level_pct": self._generate_fuel_level(
                ambulance
            ),
            "engine_temperature_c": self._generate_engine_temperature(
                ambulance
            ),
            "battery_voltage": self._generate_battery_voltage(
                ambulance
            ),
            "status": ambulance.status,
        }
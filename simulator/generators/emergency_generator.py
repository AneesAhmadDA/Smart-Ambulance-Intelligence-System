import random

from simulator.config.simulation_config import SimulationConfig
from simulator.models.incident import (
    INCIDENT_SEVERITIES,
    INCIDENT_TYPES,
    Incident,
    create_incident,
)
from simulator.models.zone import Zone


class EmergencyGenerator:
    """
    Generates synthetic emergency incidents for the simulation.

    The generator is responsible only for creating emergency incidents.
    It does not dispatch ambulances or change ambulance states.
    """

    def __init__(
        self,
        zones: list[Zone],
        config: SimulationConfig,
    ):
        """
        Initialize the emergency generator.

        Args:
            zones: Available city zones.
            config: Simulation configuration.
        """

        if not zones:
            raise ValueError(
                "At least one zone is required."
            )

        self.zones = zones
        self.config = config

        self.random = random.Random(
            config.random_seed
        )

        self._incident_sequence = 0

    def _generate_incident_id(self) -> str:
        """
        Generate a unique incident ID.
        """

        self._incident_sequence += 1

        return f"INC-{10000 + self._incident_sequence}"

    def _select_incident_type(self) -> str:
        """
        Randomly select an incident type.
        """

        return self.random.choice(INCIDENT_TYPES)

    def _select_severity(self) -> str:
        """
        Randomly select an incident severity.

        The probability distribution gives higher-severity incidents
        a lower probability than ordinary incidents.
        """

        severity_weights = {
            "LOW": 0.30,
            "MEDIUM": 0.40,
            "HIGH": 0.22,
            "CRITICAL": 0.08,
        }

        severities = list(severity_weights.keys())
        weights = list(severity_weights.values())

        return self.random.choices(
            severities,
            weights=weights,
            k=1,
        )[0]

    def _select_zone(self) -> Zone:
        """
        Randomly select the zone where the emergency occurs.
        """

        return self.random.choice(self.zones)

    def _generate_location(
        self,
        zone: Zone,
    ) -> tuple[float, float]:
        """
        Generate a synthetic incident location near the selected
        zone's geographical center.

        The generated point remains within a small operational
        radius around the zone center.
        """

        latitude_offset = self.random.uniform(
            -0.008,
            0.008,
        )

        longitude_offset = self.random.uniform(
            -0.008,
            0.008,
        )

        latitude = zone.latitude_center + latitude_offset
        longitude = zone.longitude_center + longitude_offset

        return latitude, longitude

    def generate_incident(self) -> Incident:
        """
        Generate one synthetic emergency incident.

        Returns:
            A validated Incident object with status REPORTED.
        """

        incident_id = self._generate_incident_id()

        incident_type = self._select_incident_type()

        severity = self._select_severity()

        zone = self._select_zone()

        latitude, longitude = self._generate_location(zone)

        incident = create_incident(
            incident_id=incident_id,
            incident_type=incident_type,
            severity=severity,
            latitude=latitude,
            longitude=longitude,
            zone_id=zone.zone_id,
            zones=self.zones,
            status="REPORTED",
        )

        return incident

    def generate_incidents(
        self,
        count: int,
    ) -> list[Incident]:
        """
        Generate multiple synthetic emergency incidents.

        Args:
            count: Number of incidents to generate.

        Returns:
            List of validated Incident objects.
        """

        if count <= 0:
            raise ValueError(
                "count must be greater than zero."
            )

        return [
            self.generate_incident()
            for _ in range(count)
        ]
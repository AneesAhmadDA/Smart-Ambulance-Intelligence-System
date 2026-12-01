import random

from simulator.models.hospital import Hospital


HOSPITAL_STATUSES = (
    "NORMAL",
    "BUSY",
    "HIGH_LOAD",
    "CRITICAL",
)


class HospitalCapacityGenerator:
    """
    Generates dynamic synthetic hospital capacity changes.

    This generator updates hospital capacity only. It does not
    dispatch ambulances or manage incidents.
    """

    def __init__(
        self,
        random_seed: int = 42,
    ):
        self.random = random.Random(
            random_seed
        )

        self._event_sequence = 0

    def _generate_event_id(self) -> str:
        """
        Generate a unique hospital capacity event ID.
        """

        self._event_sequence += 1

        return f"HOS-{self._event_sequence:06d}"

    def _calculate_status(
        self,
        hospital: Hospital,
    ) -> str:
        """
        Determine hospital load status based on available capacity.

        These thresholds are simulation assumptions.
        """

        emergency_utilization = (
            1
            - (
                hospital.emergency_beds_available
                / hospital.emergency_beds_total
            )
        )

        icu_utilization = (
            1
            - (
                hospital.icu_beds_available
                / hospital.icu_beds_total
            )
        )

        utilization = max(
            emergency_utilization,
            icu_utilization,
        )

        if utilization < 0.50:
            return "NORMAL"

        if utilization < 0.75:
            return "BUSY"

        if utilization < 0.90:
            return "HIGH_LOAD"

        return "CRITICAL"

    def update_capacity(
        self,
        hospital: Hospital,
        event_timestamp: str,
    ) -> dict:
        """
        Generate one dynamic capacity update for a hospital.

        The available bed counts change by a small synthetic amount.
        """

        emergency_change = self.random.randint(
            -3,
            2,
        )

        icu_change = self.random.randint(
            -2,
            1,
        )

        hospital.emergency_beds_available = max(
            0,
            min(
                hospital.emergency_beds_total,
                hospital.emergency_beds_available
                + emergency_change,
            ),
        )

        hospital.icu_beds_available = max(
            0,
            min(
                hospital.icu_beds_total,
                hospital.icu_beds_available
                + icu_change,
            ),
        )

        hospital.status = self._calculate_status(
            hospital
        )

        return {
            "event_id": self._generate_event_id(),
            "event_timestamp": event_timestamp,
            "hospital_id": hospital.hospital_id,
            "emergency_beds_total": (
                hospital.emergency_beds_total
            ),
            "emergency_beds_available": (
                hospital.emergency_beds_available
            ),
            "icu_beds_total": hospital.icu_beds_total,
            "icu_beds_available": (
                hospital.icu_beds_available
            ),
            "status": hospital.status,
        }
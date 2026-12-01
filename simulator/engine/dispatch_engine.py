from simulator.engine.ambulance_engine import (
    AmbulanceStateMachine,
)
from simulator.models.ambulance import Ambulance
from simulator.models.incident import Incident
from simulator.models.dispatch_center import DispatchCenter
from simulator.generators.dispatch_generator import (
    DispatchEvent,
    create_dispatch_event,
)
from simulator.utils.geo_utils import calculate_distance_km


class DispatchEngine:
    """
    Responsible for assigning available ambulances to incidents.

    Dispatch strategy:

    1. Consider only AVAILABLE ambulances.
    2. Prefer ambulances in the same zone as the incident.
    3. Within the preferred group, select the nearest ambulance.
    4. If no same-zone ambulance is available, select the nearest
       AVAILABLE ambulance from another zone.
    5. Transition the selected ambulance to DISPATCHED.
    """

    def __init__(
        self,
        ambulances: list[Ambulance],
        dispatch_centers: list[DispatchCenter],
    ):
        if not ambulances:
            raise ValueError(
                "At least one ambulance is required."
            )

        if not dispatch_centers:
            raise ValueError(
                "At least one dispatch center is required."
            )

        self.ambulances = ambulances
        self.dispatch_centers = dispatch_centers

        self._event_sequence = 0

    def _generate_event_id(self) -> str:
        """
        Generate a unique dispatch event ID.
        """

        self._event_sequence += 1

        return f"DSP-{self._event_sequence:06d}"

    def _find_dispatch_center(
        self,
        ambulance: Ambulance,
    ) -> DispatchCenter:
        """
        Find the ambulance's home dispatch center.
        """

        for center in self.dispatch_centers:
            if center.dispatch_center_id == ambulance.home_station_id:
                return center

        raise ValueError(
            f"Dispatch center '{ambulance.home_station_id}' "
            f"not found for ambulance '{ambulance.ambulance_id}'."
        )

    def _find_available_ambulances(
        self,
    ) -> list[Ambulance]:
        """
        Return all currently AVAILABLE ambulances.
        """

        return [
            ambulance
            for ambulance in self.ambulances
            if ambulance.status == "AVAILABLE"
        ]

    def _select_ambulance(
        self,
        incident: Incident,
    ) -> Ambulance | None:
        """
        Select the most appropriate available ambulance.

        Same-zone ambulances are preferred.
        Within the selected group, the nearest ambulance is chosen.
        """

        available = self._find_available_ambulances()

        if not available:
            return None

        same_zone = [
            ambulance
            for ambulance in available
            if ambulance.zone_id == incident.zone_id
        ]

        candidates = same_zone if same_zone else available

        return min(
            candidates,
            key=lambda ambulance: calculate_distance_km(
                ambulance.latitude,
                ambulance.longitude,
                incident.latitude,
                incident.longitude,
            ),
        )

    def dispatch_incident(
        self,
        incident: Incident,
        event_timestamp: str,
    ) -> DispatchEvent | None:
        """
        Dispatch an available ambulance to an incident.

        Returns:
            A DISPATCHED DispatchEvent if an ambulance is available.
            None if no ambulance is currently available.
        """

        ambulance = self._select_ambulance(incident)

        if ambulance is None:
            return None

        state_machine = AmbulanceStateMachine(
            ambulance
        )

        state_machine.transition_to(
            "DISPATCHED"
        )

        dispatch_center = self._find_dispatch_center(
            ambulance
        )

        event = create_dispatch_event(
            event_id=self._generate_event_id(),
            event_timestamp=event_timestamp,
            incident_id=incident.incident_id,
            ambulance_id=ambulance.ambulance_id,
            event_type="DISPATCHED",
            priority=incident.severity,
            dispatch_center_id=dispatch_center.dispatch_center_id,
        )

        return event
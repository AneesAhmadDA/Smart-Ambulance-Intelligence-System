from simulator.config.constants import AMBULANCE_STATUSES
from simulator.models.ambulance import Ambulance


# Approved ambulance lifecycle.
# Each key represents the current state.
# The tuple contains the only states that can follow it.
VALID_AMBULANCE_TRANSITIONS = {
    "AVAILABLE": (
        "DISPATCHED",
        "OUT_OF_SERVICE",
    ),
    "DISPATCHED": (
        "EN_ROUTE_TO_SCENE",
    ),
    "EN_ROUTE_TO_SCENE": (
        "ARRIVED_AT_SCENE",
    ),
    "ARRIVED_AT_SCENE": (
        "PATIENT_ONBOARD",
    ),
    "PATIENT_ONBOARD": (
        "EN_ROUTE_TO_HOSPITAL",
    ),
    "EN_ROUTE_TO_HOSPITAL": (
        "AT_HOSPITAL",
    ),
    "AT_HOSPITAL": (
        "RETURNING",
    ),
    "RETURNING": (
        "AVAILABLE",
    ),
    "OUT_OF_SERVICE": (),
}


class AmbulanceStateMachine:
    """
    Controls valid ambulance state transitions.

    The state machine prevents the simulator from moving an ambulance
    directly between operational states that are not allowed by the
    approved ambulance lifecycle.
    """

    def __init__(self, ambulance: Ambulance):
        """
        Initialize the state machine with an ambulance.

        Args:
            ambulance: Ambulance object whose status will be controlled.
        """

        if ambulance.status not in AMBULANCE_STATUSES:
            raise ValueError(
                f"Invalid initial ambulance status: '{ambulance.status}'"
            )

        self.ambulance = ambulance

    @property
    def current_status(self) -> str:
        """
        Return the ambulance's current status.
        """

        return self.ambulance.status

    def can_transition_to(self, new_status: str) -> bool:
        """
        Check whether the ambulance can move from its current status
        to the requested new status.

        Args:
            new_status: Desired ambulance status.

        Returns:
            True if the transition is valid, otherwise False.
        """

        if new_status not in AMBULANCE_STATUSES:
            return False

        allowed_states = VALID_AMBULANCE_TRANSITIONS.get(
            self.ambulance.status,
            (),
        )

        return new_status in allowed_states

    def transition_to(self, new_status: str) -> None:
        """
        Perform a validated ambulance state transition.

        Args:
            new_status: Desired ambulance status.

        Raises:
            ValueError: If the requested transition is invalid.
        """

        if new_status not in AMBULANCE_STATUSES:
            raise ValueError(
                f"Unknown ambulance status '{new_status}'. "
                f"Expected one of: {AMBULANCE_STATUSES}"
            )

        if not self.can_transition_to(new_status):
            raise ValueError(
                f"Invalid ambulance state transition: "
                f"{self.ambulance.status} -> {new_status}"
            )

        self.ambulance.status = new_status
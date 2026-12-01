from dataclasses import dataclass


DISPATCH_EVENT_TYPES = (
    "DISPATCHED",
    "DEPARTED",
    "ARRIVED_SCENE",
    "PATIENT_PICKUP",
    "ARRIVED_HOSPITAL",
    "COMPLETED",
)


@dataclass
class DispatchEvent:
    """
    Represents a synthetic dispatch lifecycle event.
    """

    event_id: str
    event_timestamp: str
    incident_id: str
    ambulance_id: str
    event_type: str
    priority: str
    dispatch_center_id: str


def create_dispatch_event(
    event_id: str,
    event_timestamp: str,
    incident_id: str,
    ambulance_id: str,
    event_type: str,
    priority: str,
    dispatch_center_id: str,
) -> DispatchEvent:
    """
    Create a validated synthetic dispatch event.
    """

    if not event_id:
        raise ValueError("event_id cannot be empty.")

    if not event_timestamp:
        raise ValueError("event_timestamp cannot be empty.")

    if not incident_id:
        raise ValueError("incident_id cannot be empty.")

    if not ambulance_id:
        raise ValueError("ambulance_id cannot be empty.")

    if event_type not in DISPATCH_EVENT_TYPES:
        raise ValueError(
            f"Invalid dispatch event type '{event_type}'. "
            f"Expected one of: {DISPATCH_EVENT_TYPES}"
        )

    if priority not in ("LOW", "MEDIUM", "HIGH", "CRITICAL"):
        raise ValueError(
            f"Invalid priority '{priority}'."
        )

    if not dispatch_center_id:
        raise ValueError(
            "dispatch_center_id cannot be empty."
        )

    return DispatchEvent(
        event_id=event_id,
        event_timestamp=event_timestamp,
        incident_id=incident_id,
        ambulance_id=ambulance_id,
        event_type=event_type,
        priority=priority,
        dispatch_center_id=dispatch_center_id,
    )
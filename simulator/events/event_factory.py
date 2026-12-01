from dataclasses import asdict, is_dataclass

from simulator.events.event_validator import EventValidator


class EventFactory:

    @staticmethod
    def create_event(event_type, event):
        """
        Convert an event object into a validated dictionary.

        Supported event types:
        - ambulance-telemetry
        - emergency-events
        - dispatch-events
        - hospital-capacity
        """

        if is_dataclass(event):
            event_dict = asdict(event)

        elif isinstance(event, dict):
            event_dict = event.copy()

        else:
            raise TypeError(
                "Event must be a dataclass instance or dictionary."
            )

        EventValidator.validate(
            event_type,
            event_dict,
        )

        return event_dict
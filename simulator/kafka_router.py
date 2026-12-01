EVENT_TOPIC_MAP = {
    "ambulance-telemetry": "ambulance-telemetry",
    "emergency-events": "emergency-events",
    "dispatch-events": "dispatch-events",
    "hospital-capacity": "hospital-capacity",
}


EVENT_KEY_FIELDS = {
    "ambulance-telemetry": "ambulance_id",
    "emergency-events": "incident_id",
    "dispatch-events": "incident_id",
    "hospital-capacity": "hospital_id",
}


def get_topic(event_type):
    """
    Return the Kafka topic for an event type.
    """

    if event_type not in EVENT_TOPIC_MAP:
        raise ValueError(
            f"Unsupported event type: {event_type}"
        )

    return EVENT_TOPIC_MAP[event_type]


def get_key(event_type, event):
    """
    Extract the Kafka message key from an event.
    """

    if event_type not in EVENT_KEY_FIELDS:
        raise ValueError(
            f"Unsupported event type: {event_type}"
        )

    key_field = EVENT_KEY_FIELDS[event_type]

    if key_field not in event:
        raise ValueError(
            f"Missing Kafka key field: {key_field}"
        )
    return str(event[key_field])
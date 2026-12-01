from datetime import datetime

from simulator.config.constants import AMBULANCE_STATUSES
from simulator.models.incident import (
    INCIDENT_TYPES,
    INCIDENT_SEVERITIES,
    INCIDENT_STATUSES,
)
from simulator.generators.dispatch_generator import DISPATCH_EVENT_TYPES
from simulator.generators.hospital_generator import HOSPITAL_STATUSES


PRIORITIES = (
    "LOW",
    "MEDIUM",
    "HIGH",
    "CRITICAL",
)

EVENT_TYPES = (
    "ambulance-telemetry",
    "emergency-events",
    "dispatch-events",
    "hospital-capacity",
)


class EventValidationError(ValueError):
    """Raised when an event fails validation."""


class EventValidator:

    @staticmethod
    def _validate_event_type(event_type):
        if event_type not in EVENT_TYPES:
            raise EventValidationError(
                f"Invalid event type: {event_type}"
            )

    @staticmethod
    def _validate_required_fields(event, required_fields):
        missing_fields = [
            field
            for field in required_fields
            if field not in event
        ]

        if missing_fields:
            raise EventValidationError(
                f"Missing required fields: {missing_fields}"
            )

    @staticmethod
    def _validate_string(value, field_name):
        if not isinstance(value, str) or not value.strip():
            raise EventValidationError(
                f"{field_name} must be a non-empty string"
            )

    @staticmethod
    def _validate_timestamp(timestamp):
        if not isinstance(timestamp, str):
            raise EventValidationError(
                "event_timestamp must be a string"
            )

        if not timestamp.endswith("Z"):
            raise EventValidationError(
                "event_timestamp must use UTC format ending with 'Z'"
            )

        try:
            datetime.fromisoformat(
                timestamp.replace("Z", "+00:00")
            )
        except ValueError:
            raise EventValidationError(
                "event_timestamp must be a valid ISO-8601 timestamp"
            )

    @staticmethod
    def _validate_coordinates(latitude, longitude):
        if not isinstance(latitude, (int, float)):
            raise EventValidationError(
                "latitude must be numeric"
            )

        if not isinstance(longitude, (int, float)):
            raise EventValidationError(
                "longitude must be numeric"
            )

        if not -90 <= latitude <= 90:
            raise EventValidationError(
                "latitude must be between -90 and 90"
            )

        if not -180 <= longitude <= 180:
            raise EventValidationError(
                "longitude must be between -180 and 180"
            )

    @staticmethod
    def _validate_number(value, field_name):
        if not isinstance(value, (int, float)):
            raise EventValidationError(
                f"{field_name} must be numeric"
            )

    @staticmethod
    def _validate_range(value, field_name, minimum, maximum):
        EventValidator._validate_number(value, field_name)

        if not minimum <= value <= maximum:
            raise EventValidationError(
                f"{field_name} must be between "
                f"{minimum} and {maximum}"
            )

    @classmethod
    def validate_telemetry(cls, event):
        required_fields = (
            "event_id",
            "event_timestamp",
            "ambulance_id",
            "latitude",
            "longitude",
            "speed_kmh",
            "heading",
            "fuel_level_pct",
            "engine_temperature_c",
            "battery_voltage",
            "status",
        )

        cls._validate_required_fields(event, required_fields)

        cls._validate_string(event["event_id"], "event_id")
        cls._validate_timestamp(event["event_timestamp"])
        cls._validate_string(event["ambulance_id"], "ambulance_id")

        cls._validate_coordinates(
            event["latitude"],
            event["longitude"],
        )

        cls._validate_range(
            event["speed_kmh"],
            "speed_kmh",
            0,
            200,
        )

        cls._validate_range(
            event["heading"],
            "heading",
            0,
            360,
        )

        cls._validate_range(
            event["fuel_level_pct"],
            "fuel_level_pct",
            0,
            100,
        )

        cls._validate_range(
            event["engine_temperature_c"],
            "engine_temperature_c",
            -50,
            150,
        )

        cls._validate_range(
            event["battery_voltage"],
            "battery_voltage",
            0,
            20,
        )

        if event["status"] not in AMBULANCE_STATUSES:
            raise EventValidationError(
                f"Invalid ambulance status: {event['status']}"
            )

        return True

    @classmethod
    def validate_emergency(cls, event):
        required_fields = (
            "event_id",
            "event_timestamp",
            "incident_id",
            "incident_type",
            "severity",
            "latitude",
            "longitude",
            "zone_id",
            "status",
        )

        cls._validate_required_fields(event, required_fields)

        cls._validate_string(event["event_id"], "event_id")
        cls._validate_timestamp(event["event_timestamp"])
        cls._validate_string(event["incident_id"], "incident_id")

        cls._validate_coordinates(
            event["latitude"],
            event["longitude"],
        )

        cls._validate_string(event["zone_id"], "zone_id")

        if event["incident_type"] not in INCIDENT_TYPES:
            raise EventValidationError(
                f"Invalid incident type: {event['incident_type']}"
            )

        if event["severity"] not in INCIDENT_SEVERITIES:
            raise EventValidationError(
                f"Invalid incident severity: {event['severity']}"
            )

        if event["status"] not in INCIDENT_STATUSES:
            raise EventValidationError(
                f"Invalid incident status: {event['status']}"
            )

        return True

    @classmethod
    def validate_dispatch(cls, event):
        required_fields = (
            "event_id",
            "event_timestamp",
            "incident_id",
            "ambulance_id",
            "event_type",
            "priority",
            "dispatch_center_id",
        )

        cls._validate_required_fields(event, required_fields)

        cls._validate_string(event["event_id"], "event_id")
        cls._validate_timestamp(event["event_timestamp"])
        cls._validate_string(event["incident_id"], "incident_id")
        cls._validate_string(event["ambulance_id"], "ambulance_id")
        cls._validate_string(
            event["dispatch_center_id"],
            "dispatch_center_id",
        )

        if event["event_type"] not in DISPATCH_EVENT_TYPES:
            raise EventValidationError(
                f"Invalid dispatch event type: "
                f"{event['event_type']}"
            )

        if event["priority"] not in PRIORITIES:
            raise EventValidationError(
                f"Invalid dispatch priority: "
                f"{event['priority']}"
            )

        return True

    @classmethod
    def validate_hospital_capacity(cls, event):
        required_fields = (
            "event_id",
            "event_timestamp",
            "hospital_id",
            "emergency_beds_total",
            "emergency_beds_available",
            "icu_beds_total",
            "icu_beds_available",
            "status",
        )

        cls._validate_required_fields(event, required_fields)

        cls._validate_string(event["event_id"], "event_id")
        cls._validate_timestamp(event["event_timestamp"])
        cls._validate_string(event["hospital_id"], "hospital_id")

        emergency_total = event["emergency_beds_total"]
        emergency_available = event["emergency_beds_available"]

        icu_total = event["icu_beds_total"]
        icu_available = event["icu_beds_available"]

        for value, field_name in (
            (emergency_total, "emergency_beds_total"),
            (emergency_available, "emergency_beds_available"),
            (icu_total, "icu_beds_total"),
            (icu_available, "icu_beds_available"),
        ):
            if not isinstance(value, int):
                raise EventValidationError(
                    f"{field_name} must be an integer"
                )

            if value < 0:
                raise EventValidationError(
                    f"{field_name} cannot be negative"
                )

        if emergency_available > emergency_total:
            raise EventValidationError(
                "emergency_beds_available cannot exceed "
                "emergency_beds_total"
            )

        if icu_available > icu_total:
            raise EventValidationError(
                "icu_beds_available cannot exceed "
                "icu_beds_total"
            )

        if event["status"] not in HOSPITAL_STATUSES:
            raise EventValidationError(
                f"Invalid hospital status: {event['status']}"
            )

        return True

    @classmethod
    def validate(cls, event_type, event):
        if not isinstance(event, dict):
            raise EventValidationError(
                "Event must be a dictionary"
            )

        cls._validate_event_type(event_type)

        if event_type == "ambulance-telemetry":
            return cls.validate_telemetry(event)

        if event_type == "emergency-events":
            return cls.validate_emergency(event)

        if event_type == "dispatch-events":
            return cls.validate_dispatch(event)

        if event_type == "hospital-capacity":
            return cls.validate_hospital_capacity(event)

        raise EventValidationError(
            f"Unsupported event type: {event_type}"
        )
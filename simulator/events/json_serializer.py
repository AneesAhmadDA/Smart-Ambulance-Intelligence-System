import json


class EventSerializationError(ValueError):
    """Raised when an event cannot be serialized or deserialized."""


class EventJSONSerializer:

    @staticmethod
    def serialize(event):
        """
        Serialize a validated event dictionary to UTF-8 JSON bytes.
        """

        if not isinstance(event, dict):
            raise EventSerializationError(
                "Event must be a dictionary."
            )

        try:
            json_string = json.dumps(
                event,
                ensure_ascii=False,
                separators=(",", ":"),
            )

            return json_string.encode("utf-8")

        except (TypeError, ValueError) as exc:
            raise EventSerializationError(
                f"Event serialization failed: {exc}"
            ) from exc

    @staticmethod
    def deserialize(payload):
        """
        Deserialize UTF-8 JSON bytes into a Python dictionary.
        """

        if isinstance(payload, bytes):
            try:
                payload = payload.decode("utf-8")

            except UnicodeDecodeError as exc:
                raise EventSerializationError(
                    "Payload is not valid UTF-8."
                ) from exc

        if not isinstance(payload, str):
            raise EventSerializationError(
                "Payload must be UTF-8 bytes or a string."
            )

        try:
            event = json.loads(payload)

        except json.JSONDecodeError as exc:
            raise EventSerializationError(
                f"Invalid JSON payload: {exc}"
            ) from exc

        if not isinstance(event, dict):
            raise EventSerializationError(
                "Deserialized JSON payload must contain an object."
            )

        return event
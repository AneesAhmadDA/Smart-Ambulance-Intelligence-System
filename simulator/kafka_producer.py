from kafka import KafkaProducer

from simulator.events.json_serializer import EventJSONSerializer


class KafkaEventProducer:

    def __init__(
        self,
        bootstrap_servers="localhost:9092",
    ):
        self.producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            key_serializer=lambda key: key.encode("utf-8"),
            value_serializer=EventJSONSerializer.serialize,
        )

    def send_event(
        self,
        topic,
        key,
        event,
    ):
        """
        Publish one event to Kafka.
        """

        future = self.producer.send(
            topic,
            key=key,
            value=event,
        )

        metadata = future.get(timeout=10)

        return metadata

    def close(self):
        """
        Flush pending messages and close the producer.
        """

        self.producer.flush()
        self.producer.close()
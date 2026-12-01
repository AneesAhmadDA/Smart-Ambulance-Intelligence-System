from simulator.kafka_producer import KafkaEventProducer
from simulator.kafka_router import get_topic, get_key


class KafkaEventPublisher:

    def __init__(self, bootstrap_servers="localhost:9092"):
        self.producer = KafkaEventProducer(
            bootstrap_servers=bootstrap_servers
        )

    def publish(self, event_type, event):
        """
        Route and publish one validated event.
        """

        topic = get_topic(event_type)
        key = get_key(event_type, event)

        metadata = self.producer.send_event(
            topic=topic,
            key=key,
            event=event,
        )

        return metadata

    def close(self):
        self.producer.close()
from simulator.kafka_producer import KafkaEventProducer


event = {
    "event_id": "P47-TEST-002",
    "event_timestamp": "2026-09-19T17:00:00Z",
    "ambulance_id": "AMB-002",
    "latitude": 34.0121,
    "longitude": 71.5789,
    "speed_kmh": 45.0,
    "heading": 180.0,
    "fuel_level_pct": 75.0,
    "engine_temperature_c": 85.0,
    "battery_voltage": 13.8,
    "status": "EN_ROUTE_TO_SCENE",
}


producer = KafkaEventProducer(
    bootstrap_servers="localhost:9092"
)

try:

    metadata = producer.send_event(
        topic="ambulance-telemetry",
        key="AMB-001",
        event=event,
    )

    print("MESSAGE SENT SUCCESSFULLY")
    print("Topic     :", metadata.topic)
    print("Partition :", metadata.partition)
    print("Offset    :", metadata.offset)

finally:

    producer.close()
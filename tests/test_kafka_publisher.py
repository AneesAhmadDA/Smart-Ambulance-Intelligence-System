from simulator.kafka_publisher import KafkaEventPublisher


event = {
    "event_id": "P49-TEST-001",
    "event_timestamp": "2026-09-20T00:00:00Z",
    "ambulance_id": "AMB-003",
    "latitude": 34.0121,
    "longitude": 71.5789,
    "speed_kmh": 40.0,
    "heading": 180.0,
    "fuel_level_pct": 80.0,
    "engine_temperature_c": 84.0,
    "battery_voltage": 13.8,
    "status": "EN_ROUTE_TO_SCENE",
}


publisher = KafkaEventPublisher(
    bootstrap_servers="localhost:9092"
)

try:

    metadata = publisher.publish(
        event_type="ambulance-telemetry",
        event=event,
    )

    print("P4.9 PUBLISH SUCCESS")
    print("Topic     :", metadata.topic)
    print("Partition :", metadata.partition)
    print("Offset    :", metadata.offset)

finally:

    publisher.close()
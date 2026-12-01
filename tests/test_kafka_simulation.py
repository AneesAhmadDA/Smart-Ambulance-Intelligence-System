from simulator.engine.simulation_engine import SimulationEngine
from simulator.kafka_publisher import KafkaEventPublisher


publisher = KafkaEventPublisher(
    bootstrap_servers="localhost:9092"
)

try:
    engine = SimulationEngine(
        kafka_publisher=publisher
    )

    result = engine.run_once()

    print()
    print("=" * 70)
    print("P4.9 SIMULATOR → KAFKA INTEGRATION")
    print("=" * 70)

    print("Emergency events :", 1 if result["incident"] else 0)
    print("Dispatch events  :", 1 if result["dispatch_event"] else 0)
    print("Telemetry events :", len(result["telemetry_events"]))
    print("Hospital events  :", len(result["hospital_events"]))

    print()
    print("Memory event counts:")
    print("  emergency-events    :", len(engine.events["emergency-events"]))
    print("  dispatch-events     :", len(engine.events["dispatch-events"]))
    print("  ambulance-telemetry :", len(engine.events["ambulance-telemetry"]))
    print("  hospital-capacity   :", len(engine.events["hospital-capacity"]))

    print()
    print("SIMULATOR → KAFKA PUBLISH SUCCESS")
    print("=" * 70)

finally:
    publisher.close()
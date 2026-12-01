"""
P2.14 — Continuous Runtime & Interval Verification

This test verifies that SimulationEngine supports genuine
wall-clock continuous execution.

Finite-cycle execution remains fast and deterministic.

Continuous execution must honor:

- emergency_interval_seconds
- telemetry_interval_seconds
- hospital_update_interval_seconds
- simulation_speed
"""

import threading
import time

from simulator.config.simulation_config import SimulationConfig
from simulator.engine.simulation_engine import SimulationEngine
from simulator.events.event_validator import EventValidator


TEST_FLEET_SIZE = 10

TEST_RUNTIME_SECONDS = 5

EMERGENCY_INTERVAL = 2.0
TELEMETRY_INTERVAL = 1.0
HOSPITAL_INTERVAL = 3.0


def test_runtime_configuration():

    config = SimulationConfig(
        fleet_size=TEST_FLEET_SIZE,
        emergency_interval_seconds=EMERGENCY_INTERVAL,
        telemetry_interval_seconds=TELEMETRY_INTERVAL,
        hospital_update_interval_seconds=HOSPITAL_INTERVAL,
        simulation_speed=1.0,
        random_seed=42,
    )

    assert config.fleet_size > 0
    assert config.emergency_interval_seconds > 0
    assert config.telemetry_interval_seconds > 0
    assert config.hospital_update_interval_seconds > 0
    assert config.simulation_speed > 0

    print(
        "Runtime configuration validation passed."
    )

    return config


def test_continuous_simulation_initialization(config):

    engine = SimulationEngine(config)

    assert engine.running is False
    assert len(engine.ambulances) == TEST_FLEET_SIZE

    print(
        "Continuous simulation initialization passed."
    )

    return engine


def test_continuous_wall_clock_execution(engine):

    start_time = time.monotonic()

    simulation_thread = threading.Thread(
        target=engine.run,
        kwargs={"cycles": None},
        daemon=True,
    )

    simulation_thread.start()

    time.sleep(TEST_RUNTIME_SECONDS)

    engine.stop()

    simulation_thread.join(
        timeout=2.0
    )

    end_time = time.monotonic()

    runtime = end_time - start_time

    print(
        f"Wall-clock runtime: {runtime:.3f} seconds"
    )

    assert runtime >= (
        TEST_RUNTIME_SECONDS - 0.5
    )

    assert simulation_thread.is_alive() is False

    print(
        "Continuous wall-clock execution passed."
    )


def test_expected_event_generation(engine):

    emergency_events = engine.events[
        "emergency-events"
    ]

    telemetry_events = engine.events[
        "ambulance-telemetry"
    ]

    hospital_events = engine.events[
        "hospital-capacity"
    ]

    print(
        f"Emergency events generated : "
        f"{len(emergency_events)}"
    )

    print(
        f"Telemetry events generated : "
        f"{len(telemetry_events)}"
    )

    print(
        f"Hospital events generated  : "
        f"{len(hospital_events)}"
    )

    # During ~5 seconds at 1x speed:
    #
    # Emergency every 2 sec
    # -> approximately 2 events
    #
    # Telemetry every 1 sec
    # -> approximately 5 * fleet size events
    #
    # Hospital every 3 sec
    # -> approximately 1 update
    #
    # We use lower bounds rather than exact counts because
    # wall-clock scheduling naturally has small timing variation.

    assert len(emergency_events) >= 2

    assert len(telemetry_events) >= (
        TEST_FLEET_SIZE * 4
    )

    assert len(hospital_events) >= 1

    print(
        "Expected runtime event generation passed."
    )


def test_event_timestamps(engine):

    all_events = []

    for event_stream in engine.events.values():

        all_events.extend(
            event_stream
        )

    assert len(all_events) > 0

    for event in all_events:

        assert "event_timestamp" in event

        assert isinstance(
            event["event_timestamp"],
            str,
        )

    print(
        f"Timestamped events: {len(all_events)}"
    )

    print(
        "Event timestamp verification passed."
    )


def test_runtime_event_contracts(engine):

    event_type_mapping = {
        "ambulance-telemetry":
            "ambulance-telemetry",

        "emergency-events":
            "emergency-events",

        "dispatch-events":
            "dispatch-events",

        "hospital-capacity":
            "hospital-capacity",
    }

    total_validated = 0

    for stream_name, event_type in (
        event_type_mapping.items()
    ):

        for event in engine.events[
            stream_name
        ]:

            EventValidator.validate(
                event_type,
                event,
            )

            total_validated += 1

    assert total_validated > 0

    print(
        "Runtime event contract validation passed."
    )


def test_ambulance_state_preservation(engine):

    assert len(engine.ambulances) == (
        TEST_FLEET_SIZE
    )

    for ambulance in engine.ambulances:

        assert ambulance.ambulance_id
        assert ambulance.latitude is not None
        assert ambulance.longitude is not None
        assert ambulance.status

    print(
        "Ambulance state preservation passed."
    )


def test_clean_shutdown(engine):

    engine.stop()

    assert engine.running is False

    print(
        "Clean simulation shutdown passed."
    )


def run_p2_14_validation():

    print()
    print("=" * 70)
    print(
        "P2.14 — CONTINUOUS RUNTIME VERIFICATION"
    )
    print("=" * 70)

    config = (
        test_runtime_configuration()
    )

    engine = (
        test_continuous_simulation_initialization(
            config
        )
    )

    test_continuous_wall_clock_execution(
        engine
    )

    test_expected_event_generation(
        engine
    )

    test_event_timestamps(
        engine
    )

    test_runtime_event_contracts(
        engine
    )

    test_ambulance_state_preservation(
        engine
    )

    test_clean_shutdown(
        engine
    )

    print()
    print("=" * 70)
    print(
        "P2.14 CONTINUOUS RUNTIME VALIDATION PASSED"
    )
    print("=" * 70)


if __name__ == "__main__":
    run_p2_14_validation()
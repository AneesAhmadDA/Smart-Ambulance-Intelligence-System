from simulator.config.simulation_config import SimulationConfig
from simulator.engine.dispatch_engine import DispatchEngine
from simulator.engine.movement_engine import MovementEngine
from simulator.engine.simulation_engine import SimulationEngine
from simulator.generators.emergency_generator import EmergencyGenerator
from simulator.generators.hospital_generator import HospitalCapacityGenerator
from simulator.generators.telemetry_generator import TelemetryGenerator


def test_default_initialization():
    engine = SimulationEngine()

    assert len(engine.zones) == 6
    assert len(engine.hospitals) == 20
    assert len(engine.dispatch_centers) == 6
    assert len(engine.ambulances) == 100

    print("Default SimulationEngine initialization passed.")


def test_all_ambulances_initially_available():
    engine = SimulationEngine()

    for ambulance in engine.ambulances:
        assert ambulance.status == "AVAILABLE"

    print("Initial ambulance availability passed.")


def test_hospitals_initial_state():
    engine = SimulationEngine()

    for hospital in engine.hospitals:
        assert (
            hospital.emergency_beds_available
            == hospital.emergency_beds_total
        )

        assert (
            hospital.icu_beds_available
            == hospital.icu_beds_total
        )

        assert hospital.status == "NORMAL"

    print("Hospital initial state passed.")


def test_generators_and_engines_initialized():
    engine = SimulationEngine()

    assert isinstance(
        engine.emergency_generator,
        EmergencyGenerator,
    )

    assert isinstance(
        engine.telemetry_generator,
        TelemetryGenerator,
    )

    assert isinstance(
        engine.hospital_capacity_generator,
        HospitalCapacityGenerator,
    )

    assert isinstance(
        engine.dispatch_engine,
        DispatchEngine,
    )

    assert isinstance(
        engine.movement_engine,
        MovementEngine,
    )

    print("Generator and engine initialization passed.")


def test_custom_configuration():
    config = SimulationConfig(
        fleet_size=50,
        hospital_count=20,
        zone_count=6,
        random_seed=123,
    )

    engine = SimulationEngine(config)

    assert len(engine.ambulances) == 50
    assert len(engine.hospitals) == 20
    assert len(engine.zones) == 6

    print("Custom fleet configuration passed.")


def test_invalid_fleet_configuration():
    config = SimulationConfig(
        fleet_size=0
    )

    try:
        SimulationEngine(config)
        assert False, "Expected ValueError for fleet_size=0."
    except ValueError:
        pass

    print("Invalid configuration validation passed.")


def test_large_fleet_initialization():
    config = SimulationConfig(
        fleet_size=500
    )

    engine = SimulationEngine(config)

    assert len(engine.ambulances) == 500

    print("Large fleet initialization passed.")


# ==============================================================
# P2.11-B TESTS
# ==============================================================


def test_process_emergency_creates_incident_and_dispatch():
    engine = SimulationEngine()

    event_timestamp = "2026-09-16T15:20:12Z"

    incident, dispatch_event = engine.process_emergency(
        event_timestamp=event_timestamp
    )

    assert incident is not None
    assert incident.status == "REPORTED"

    assert dispatch_event is not None

    assert dispatch_event.incident_id == incident.incident_id

    assert dispatch_event.event_timestamp == event_timestamp

    assert dispatch_event.event_type == "DISPATCHED"

    print(
        "Emergency generation → dispatch integration passed."
    )


def test_process_emergency_dispatches_available_ambulance():
    engine = SimulationEngine()

    event_timestamp = "2026-09-16T15:20:12Z"

    available_before = sum(
        1
        for ambulance in engine.ambulances
        if ambulance.status == "AVAILABLE"
    )

    incident, dispatch_event = engine.process_emergency(
        event_timestamp=event_timestamp
    )

    assert incident is not None
    assert dispatch_event is not None

    dispatched_ambulance = next(
        ambulance
        for ambulance in engine.ambulances
        if ambulance.ambulance_id
        == dispatch_event.ambulance_id
    )

    assert dispatched_ambulance.status == "DISPATCHED"

    available_after = sum(
        1
        for ambulance in engine.ambulances
        if ambulance.status == "AVAILABLE"
    )

    assert available_after == available_before - 1

    print(
        "Available ambulance → DISPATCHED transition passed."
    )


def test_process_emergency_without_available_ambulance():
    engine = SimulationEngine()

    for ambulance in engine.ambulances:
        ambulance.status = "OUT_OF_SERVICE"

    event_timestamp = "2026-09-16T15:20:12Z"

    incident, dispatch_event = engine.process_emergency(
        event_timestamp=event_timestamp
    )

    assert incident is not None
    assert incident.status == "REPORTED"

    assert dispatch_event is None

    print(
        "No-available-ambulance handling passed."
    )


def test_multiple_emergencies_dispatch_multiple_ambulances():
    engine = SimulationEngine()

    timestamp_1 = "2026-09-16T15:20:12Z"
    timestamp_2 = "2026-09-16T15:20:42Z"
    timestamp_3 = "2026-09-16T15:21:12Z"

    incident_1, dispatch_1 = engine.process_emergency(
        event_timestamp=timestamp_1
    )

    incident_2, dispatch_2 = engine.process_emergency(
        event_timestamp=timestamp_2
    )

    incident_3, dispatch_3 = engine.process_emergency(
        event_timestamp=timestamp_3
    )

    assert dispatch_1 is not None
    assert dispatch_2 is not None
    assert dispatch_3 is not None

    incident_ids = {
        incident_1.incident_id,
        incident_2.incident_id,
        incident_3.incident_id,
    }

    assert len(incident_ids) == 3

    assert dispatch_1.incident_id == incident_1.incident_id
    assert dispatch_2.incident_id == incident_2.incident_id
    assert dispatch_3.incident_id == incident_3.incident_id

    ambulance_ids = {
        dispatch_1.ambulance_id,
        dispatch_2.ambulance_id,
        dispatch_3.ambulance_id,
    }

    assert len(ambulance_ids) == 3

    print(
        "Multiple emergency → dispatch integration passed."
    )


def test_dispatch_event_has_valid_priority():
    engine = SimulationEngine()

    event_timestamp = "2026-09-16T15:20:12Z"

    incident, dispatch_event = engine.process_emergency(
        event_timestamp=event_timestamp
    )

    assert incident is not None
    assert dispatch_event is not None

    valid_priorities = {
        "LOW",
        "MEDIUM",
        "HIGH",
        "CRITICAL",
    }

    assert dispatch_event.priority in valid_priorities

    print("Dispatch priority validation passed.")


# ==============================================================
# P2.11-C TESTS
# ==============================================================


def test_start_ambulance_movement():
    engine = SimulationEngine()

    event_timestamp = "2026-09-16T15:20:12Z"

    incident, dispatch_event = engine.process_emergency(
        event_timestamp=event_timestamp
    )

    assert incident.status == "REPORTED"
    assert dispatch_event is not None

    ambulance = engine.start_ambulance_movement(
        incident=incident,
        dispatch_event=dispatch_event,
    )

    assert ambulance is not None

    assert (
        ambulance.ambulance_id
        == dispatch_event.ambulance_id
    )

    assert ambulance.status == "EN_ROUTE_TO_SCENE"

    assert incident.status == "DISPATCHED"

    print(
        "DISPATCHED → EN_ROUTE_TO_SCENE integration passed."
    )


def test_ambulance_moves_toward_incident():
    engine = SimulationEngine()

    event_timestamp = "2026-09-16T15:20:12Z"

    incident, dispatch_event = engine.process_emergency(
        event_timestamp=event_timestamp
    )

    ambulance = engine.start_ambulance_movement(
        incident=incident,
        dispatch_event=dispatch_event,
    )

    initial_distance = (
        engine.movement_engine.calculate_distance_to_target(
            ambulance,
            incident.latitude,
            incident.longitude,
        )
    )

    initial_latitude = ambulance.latitude
    initial_longitude = ambulance.longitude

    remaining_distance = (
        engine.move_ambulance_to_scene(
            ambulance=ambulance,
            incident=incident,
        )
    )

    final_distance = (
        engine.movement_engine.calculate_distance_to_target(
            ambulance,
            incident.latitude,
            incident.longitude,
        )
    )

    assert remaining_distance >= 0

    assert final_distance < initial_distance

    # GPS should have changed unless the ambulance was
    # already within the configured arrival threshold.
    if initial_distance > engine.config.arrival_threshold_km:
        assert (
            ambulance.latitude != initial_latitude
            or ambulance.longitude != initial_longitude
        )

    print(
        "Ambulance movement toward incident passed."
    )


def test_movement_does_not_change_ambulance_status():
    engine = SimulationEngine()

    event_timestamp = "2026-09-16T15:20:12Z"

    incident, dispatch_event = engine.process_emergency(
        event_timestamp=event_timestamp
    )

    ambulance = engine.start_ambulance_movement(
        incident=incident,
        dispatch_event=dispatch_event,
    )

    assert ambulance.status == "EN_ROUTE_TO_SCENE"

    engine.move_ambulance_to_scene(
        ambulance=ambulance,
        incident=incident,
    )

    # MovementEngine should move the ambulance,
    # but status transitions belong to the state machine.
    assert ambulance.status == "EN_ROUTE_TO_SCENE"

    print(
        "Movement/state responsibility separation passed."
    )


def test_movement_requires_en_route_status():
    engine = SimulationEngine()

    event_timestamp = "2026-09-16T15:20:12Z"

    incident, dispatch_event = engine.process_emergency(
        event_timestamp=event_timestamp
    )

    ambulance = next(
        item
        for item in engine.ambulances
        if item.ambulance_id
        == dispatch_event.ambulance_id
    )

    assert ambulance.status == "DISPATCHED"

    try:
        engine.move_ambulance_to_scene(
            ambulance=ambulance,
            incident=incident,
        )
        assert False, (
            "Expected ValueError when moving an ambulance "
            "that is not EN_ROUTE_TO_SCENE."
        )
    except ValueError:
        pass

    print(
        "Movement status validation passed."
    )


def test_start_movement_requires_dispatch_event():
    engine = SimulationEngine()

    event_timestamp = "2026-09-16T15:20:12Z"

    incident, dispatch_event = engine.process_emergency(
        event_timestamp=event_timestamp
    )

    assert dispatch_event is not None

    try:
        engine.start_ambulance_movement(
            incident=incident,
            dispatch_event=None,
        )
        assert False, (
            "Expected ValueError when dispatch_event is missing."
        )
    except ValueError:
        pass

    print(
        "Movement dispatch-event validation passed."
    )


def test_multiple_movement_steps_reduce_distance():
    engine = SimulationEngine()

    event_timestamp = "2026-09-16T15:20:12Z"

    incident, dispatch_event = engine.process_emergency(
        event_timestamp=event_timestamp
    )

    ambulance = engine.start_ambulance_movement(
        incident=incident,
        dispatch_event=dispatch_event,
    )

    distances = []

    for _ in range(3):
        distance = (
            engine.move_ambulance_to_scene(
                ambulance=ambulance,
                incident=incident,
            )
        )

        distances.append(distance)

    assert distances[1] <= distances[0]
    assert distances[2] <= distances[1]

    print(
        "Multiple movement steps passed."
    )


if __name__ == "__main__":
    test_default_initialization()
    test_all_ambulances_initially_available()
    test_hospitals_initial_state()
    test_generators_and_engines_initialized()
    test_custom_configuration()
    test_invalid_fleet_configuration()
    test_large_fleet_initialization()

    test_process_emergency_creates_incident_and_dispatch()
    test_process_emergency_dispatches_available_ambulance()
    test_process_emergency_without_available_ambulance()
    test_multiple_emergencies_dispatch_multiple_ambulances()
    test_dispatch_event_has_valid_priority()

    test_start_ambulance_movement()
    test_ambulance_moves_toward_incident()
    test_movement_does_not_change_ambulance_status()
    test_movement_requires_en_route_status()
    test_start_movement_requires_dispatch_event()
    test_multiple_movement_steps_reduce_distance()

    print()
    print(
        "SimulationEngine P2.11-A + P2.11-B + "
        "P2.11-C validation passed."
    )

# ==============================================================
# P2.11-D TESTS
# ==============================================================


def test_check_scene_arrival_before_reaching_scene():
    engine = SimulationEngine()

    event_timestamp = "2026-09-16T15:20:12Z"

    incident, dispatch_event = engine.process_emergency(
        event_timestamp=event_timestamp
    )

    ambulance = engine.start_ambulance_movement(
        incident=incident,
        dispatch_event=dispatch_event,
    )

    # The ambulance has just started moving.
    # It should normally still be away from the incident.
    arrived = engine.check_scene_arrival(
        ambulance=ambulance,
        incident=incident,
    )

    assert arrived is False

    assert ambulance.status == "EN_ROUTE_TO_SCENE"
    assert incident.status == "DISPATCHED"

    print(
        "Pre-arrival scene detection passed."
    )


def test_check_scene_arrival_when_at_scene():
    engine = SimulationEngine()

    event_timestamp = "2026-09-16T15:20:12Z"

    incident, dispatch_event = engine.process_emergency(
        event_timestamp=event_timestamp
    )

    ambulance = engine.start_ambulance_movement(
        incident=incident,
        dispatch_event=dispatch_event,
    )

    # Put the ambulance exactly at the incident location.
    ambulance.latitude = incident.latitude
    ambulance.longitude = incident.longitude

    arrived = engine.check_scene_arrival(
        ambulance=ambulance,
        incident=incident,
    )

    assert arrived is True

    assert ambulance.status == "ARRIVED_AT_SCENE"

    assert incident.status == "AMBULANCE_ARRIVED"

    print(
        "Scene arrival state transition passed."
    )


def test_move_until_scene_arrival():
    engine = SimulationEngine()

    event_timestamp = "2026-09-16T15:20:12Z"

    incident, dispatch_event = engine.process_emergency(
        event_timestamp=event_timestamp
    )

    ambulance = engine.start_ambulance_movement(
        incident=incident,
        dispatch_event=dispatch_event,
    )

    steps = engine.move_ambulance_until_scene_arrival(
        ambulance=ambulance,
        incident=incident,
    )

    assert steps > 0

    assert ambulance.status == "ARRIVED_AT_SCENE"

    assert incident.status == "AMBULANCE_ARRIVED"

    final_distance = (
        engine.movement_engine.calculate_distance_to_target(
            ambulance,
            incident.latitude,
            incident.longitude,
        )
    )

    assert (
        final_distance
        <= engine.config.arrival_threshold_km
    )

    print(
        "Ambulance movement until scene arrival passed."
    )


def test_scene_arrival_preserves_ambulance_identity():
    engine = SimulationEngine()

    event_timestamp = "2026-09-16T15:20:12Z"

    incident, dispatch_event = engine.process_emergency(
        event_timestamp=event_timestamp
    )

    ambulance = engine.start_ambulance_movement(
        incident=incident,
        dispatch_event=dispatch_event,
    )

    ambulance_id_before = ambulance.ambulance_id

    engine.move_ambulance_until_scene_arrival(
        ambulance=ambulance,
        incident=incident,
    )

    assert ambulance.ambulance_id == ambulance_id_before

    assert (
        dispatch_event.ambulance_id
        == ambulance.ambulance_id
    )

    print(
        "Ambulance identity preservation passed."
    )


def test_scene_arrival_requires_en_route_status():
    engine = SimulationEngine()

    event_timestamp = "2026-09-16T15:20:12Z"

    incident, dispatch_event = engine.process_emergency(
        event_timestamp=event_timestamp
    )

    ambulance = next(
        item
        for item in engine.ambulances
        if item.ambulance_id
        == dispatch_event.ambulance_id
    )

    # Ambulance is still DISPATCHED.
    assert ambulance.status == "DISPATCHED"

    try:
        engine.check_scene_arrival(
            ambulance=ambulance,
            incident=incident,
        )

        assert False, (
            "Expected ValueError when checking scene "
            "arrival before ambulance is EN_ROUTE_TO_SCENE."
        )

    except ValueError:
        pass

    print(
        "Scene arrival status validation passed."
    )


def test_scene_arrival_requires_dispatched_incident():
    engine = SimulationEngine()

    event_timestamp = "2026-09-16T15:20:12Z"

    incident, dispatch_event = engine.process_emergency(
        event_timestamp=event_timestamp
    )

    ambulance = engine.start_ambulance_movement(
        incident=incident,
        dispatch_event=dispatch_event,
    )

    # Intentionally break the expected lifecycle.
    incident.status = "REPORTED"

    try:
        engine.check_scene_arrival(
            ambulance=ambulance,
            incident=incident,
        )

        assert False, (
            "Expected ValueError when incident is not "
            "DISPATCHED."
        )

    except ValueError:
        pass

    print(
        "Incident lifecycle validation passed."
    )


def test_move_until_scene_arrival_respects_max_steps():
    engine = SimulationEngine()

    event_timestamp = "2026-09-16T15:20:12Z"

    incident, dispatch_event = engine.process_emergency(
        event_timestamp=event_timestamp
    )

    ambulance = engine.start_ambulance_movement(
        incident=incident,
        dispatch_event=dispatch_event,
    )

    try:
        engine.move_ambulance_until_scene_arrival(
            ambulance=ambulance,
            incident=incident,
            max_steps=1,
        )

        # If the first step happens to reach the scene,
        # the test is still valid.
        if ambulance.status == "ARRIVED_AT_SCENE":
            print(
                "Maximum movement-step handling passed."
            )
            return

        assert False, (
            "Expected RuntimeError when the ambulance "
            "cannot reach the scene within one step."
        )

    except RuntimeError:
        print(
            "Maximum movement-step handling passed."
        )

    def _validate_config(self):

        if self.config.fleet_size <= 0:
            raise ValueError(
                "fleet_size must be greater than 0."
            )

        if self.config.hospital_count <= 0:
            raise ValueError(
                "hospital_count must be greater than 0."
            )

        if self.config.zone_count <= 0:
            raise ValueError(
                "zone_count must be greater than 0."
            )

        if self.config.emergency_interval_seconds <= 0:
            raise ValueError(
                "emergency_interval_seconds must be greater than 0."
            )

        if self.config.telemetry_interval_seconds <= 0:
            raise ValueError(
                "telemetry_interval_seconds must be greater than 0."
            )

        if self.config.hospital_update_interval_seconds <= 0:
            raise ValueError(
                "hospital_update_interval_seconds must be greater than 0."
            )

        if self.config.simulation_speed <= 0:
            raise ValueError(
                "simulation_speed must be greater than 0."
            )

# ============================================================
# P2.11-E — Patient, Hospital & Incident Completion
# ============================================================

def test_patient_pickup():
    engine = SimulationEngine()
    incident, dispatch_event = engine.process_emergency()

    assert dispatch_event is not None

    ambulance = engine._find_ambulance(dispatch_event.ambulance_id)

    engine.start_ambulance_movement(incident, dispatch_event)
    engine.move_ambulance_until_scene_arrival(ambulance, incident)

    engine.pickup_patient(ambulance, incident)

    assert ambulance.status == "PATIENT_ONBOARD"
    assert incident.status == "PATIENT_TRANSPORT"

    print("Patient pickup passed.")


def test_hospital_selection():
    engine = SimulationEngine()
    incident, dispatch_event = engine.process_emergency()

    assert dispatch_event is not None

    ambulance = engine._find_ambulance(dispatch_event.ambulance_id)

    hospital = engine.select_hospital(ambulance)

    assert hospital is not None
    assert hospital.emergency_beds_available > 0

    print("Hospital selection passed.")


def test_start_hospital_transport():
    engine = SimulationEngine()
    incident, dispatch_event = engine.process_emergency()

    assert dispatch_event is not None

    ambulance = engine._find_ambulance(dispatch_event.ambulance_id)

    engine.start_ambulance_movement(incident, dispatch_event)
    engine.move_ambulance_until_scene_arrival(ambulance, incident)
    engine.pickup_patient(ambulance, incident)

    hospital = engine.select_hospital(ambulance)
    engine.start_hospital_transport(ambulance, incident, hospital)

    assert ambulance.status == "EN_ROUTE_TO_HOSPITAL"
    assert incident.status == "PATIENT_TRANSPORT"

    print("Hospital transport start passed.")


def test_complete_incident_journey():
    engine = SimulationEngine()

    incident, dispatch_event = engine.process_emergency()

    assert dispatch_event is not None

    engine.complete_incident_journey(
        incident,
        dispatch_event,
    )

    ambulance = engine._find_ambulance(dispatch_event.ambulance_id)

    assert ambulance.status == "AVAILABLE"
    assert incident.status == "CLOSED"

    print("Complete incident journey passed.")


def test_hospital_capacity_reduces_after_arrival():
    engine = SimulationEngine()

    incident, dispatch_event = engine.process_emergency()

    assert dispatch_event is not None

    ambulance = engine._find_ambulance(dispatch_event.ambulance_id)

    engine.start_ambulance_movement(incident, dispatch_event)
    engine.move_ambulance_until_scene_arrival(ambulance, incident)
    engine.pickup_patient(ambulance, incident)

    hospital = engine.select_hospital(ambulance)

    beds_before = hospital.emergency_beds_available

    engine.start_hospital_transport(
        ambulance,
        incident,
        hospital,
    )

    engine.move_ambulance_to_hospital(
        ambulance,
        hospital,
    )

    engine.check_hospital_arrival(
        ambulance,
        incident,
        hospital,
    )

    assert hospital.emergency_beds_available == beds_before - 1
    assert ambulance.status == "AT_HOSPITAL"
    assert incident.status == "HOSPITAL_ARRIVED"

    print("Hospital capacity reduction after arrival passed.")


def test_return_to_service():
    engine = SimulationEngine()

    incident, dispatch_event = engine.process_emergency()

    assert dispatch_event is not None

    engine.complete_incident_journey(
        incident,
        dispatch_event,
    )

    ambulance = engine._find_ambulance(dispatch_event.ambulance_id)

    assert ambulance.status == "AVAILABLE"

    print("Return to service passed.")


# ============================================================
# P2.11-F — Full Simulation Cycle
# ============================================================

def test_telemetry_generation_from_simulation_engine():
    engine = SimulationEngine()

    events = engine.generate_telemetry()

    assert len(events) == engine.config.fleet_size
    assert all(event["ambulance_id"] for event in events)
    assert all(event["event_id"] for event in events)

    print("Telemetry generation from SimulationEngine passed.")


def test_hospital_capacity_generation_from_simulation_engine():
    engine = SimulationEngine()

    events = engine.update_hospital_capacity()

    assert len(events) == engine.config.hospital_count
    assert all(event["hospital_id"] for event in events)
    assert all(event["event_id"] for event in events)

    print("Hospital capacity generation from SimulationEngine passed.")


def test_run_once():
    engine = SimulationEngine()

    result = engine.run_once()

    assert result is not None

    assert len(engine.events["emergency-events"]) >= 1
    assert len(engine.events["ambulance-telemetry"]) >= 1
    assert len(engine.events["hospital-capacity"]) >= 1

    print("Single simulation cycle passed.")


def test_run_multiple_cycles():
    engine = SimulationEngine()

    engine.run(cycles=3)

    assert len(engine.events["emergency-events"]) >= 3
    assert len(engine.events["ambulance-telemetry"]) >= 3
    assert len(engine.events["hospital-capacity"]) >= 3

    print("Multiple simulation cycles passed.")


def test_simulation_clock_advances():
    engine = SimulationEngine()

    start_time = engine.simulation_time

    engine.run(cycles=2)

    assert engine.simulation_time > start_time

    print("Simulation clock advancement passed.")


def test_simulation_stop():
    engine = SimulationEngine()

    assert engine.running is False

    engine.running = True
    engine.stop()

    assert engine.running is False

    print("Simulation stop passed.")


def test_invalid_cycle_count():
    engine = SimulationEngine()

    try:
        engine.run(cycles=0)
        assert False, "Expected ValueError for cycles=0"
    except ValueError:
        pass

    try:
        engine.run(cycles=-1)
        assert False, "Expected ValueError for negative cycles"
    except ValueError:
        pass

    print("Invalid cycle count validation passed.")

if __name__ == "__main__":
    # P2.11-A
    test_default_initialization()
    test_all_ambulances_initially_available()
    test_hospitals_initial_state()
    test_generators_and_engines_initialized()
    test_custom_configuration()
    test_invalid_fleet_configuration()
    test_large_fleet_initialization()

    # P2.11-B
    test_process_emergency_creates_incident_and_dispatch()
    test_process_emergency_dispatches_available_ambulance()
    test_process_emergency_without_available_ambulance()
    test_multiple_emergencies_dispatch_multiple_ambulances()
    test_dispatch_event_has_valid_priority()

    # P2.11-C
    test_start_ambulance_movement()
    test_ambulance_moves_toward_incident()
    test_movement_does_not_change_ambulance_status()
    test_movement_requires_en_route_status()
    test_start_movement_requires_dispatch_event()
    test_multiple_movement_steps_reduce_distance()

    # P2.11-D
    test_check_scene_arrival_before_reaching_scene()
    test_check_scene_arrival_when_at_scene()
    test_move_until_scene_arrival()
    test_scene_arrival_preserves_ambulance_identity()
    test_scene_arrival_requires_en_route_status()
    test_scene_arrival_requires_dispatched_incident()
    test_move_until_scene_arrival_respects_max_steps()

    # ============================================================
    # RUN P2.11-E TESTS
    # ============================================================

    test_patient_pickup()
    test_hospital_selection()
    test_start_hospital_transport()
    test_complete_incident_journey()
    test_hospital_capacity_reduces_after_arrival()
    test_return_to_service()


    # ============================================================
    # RUN P2.11-F TESTS
    # ============================================================

    test_telemetry_generation_from_simulation_engine()
    test_hospital_capacity_generation_from_simulation_engine()
    test_run_once()
    test_run_multiple_cycles()
    test_simulation_clock_advances()
    test_simulation_stop()
    test_invalid_cycle_count()

   
    print()
    print(
        "=================================================="
    )
    print(
        "SimulationEngine P2.11 COMPLETE validation passed."
    )
    print(
        "=================================================="
    )
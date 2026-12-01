import time
from datetime import datetime, timedelta, timezone

from simulator.config.simulation_config import SimulationConfig

from simulator.models.zone import create_zones
from simulator.models.hospital import create_hospitals
from simulator.models.dispatch_center import create_dispatch_centers
from simulator.models.ambulance import create_ambulances

from simulator.generators.emergency_generator import EmergencyGenerator
from simulator.generators.telemetry_generator import TelemetryGenerator
from simulator.generators.hospital_generator import HospitalCapacityGenerator
from simulator.generators.dispatch_generator import create_dispatch_event

from simulator.engine.ambulance_engine import AmbulanceStateMachine
from simulator.engine.dispatch_engine import DispatchEngine
from simulator.engine.movement_engine import MovementEngine

from simulator.events.event_factory import EventFactory


class SimulationEngine:
    """
    Central coordinator for the ambulance simulation.

    P2.11-A:
        Simulation initialization.

    P2.11-B:
        Emergency -> Dispatch.

    P2.11-C:
        Dispatch -> Movement.

    P2.11-D:
        Movement -> Scene Arrival.

    P2.11-E:
        Scene -> Patient Pickup -> Hospital ->
        Hospital Arrival -> Return -> Available.

    P2.11-F:
        Continuous simulation loop.
    """

    def __init__(self, config=None, kafka_publisher=None):
        self.config = config or SimulationConfig()
        self.kafka_publisher = kafka_publisher

        self._validate_config()

        # ---------------------------------------------------------
        # CITY
        # ---------------------------------------------------------

        self.zones = create_zones()

        if len(self.zones) != self.config.zone_count:
            raise ValueError(
                f"Expected {self.config.zone_count} zones, "
                f"but created {len(self.zones)}."
            )

        self.dispatch_centers = create_dispatch_centers(
            self.zones
        )

        self.hospitals = create_hospitals(
            self.zones
        )

        # ---------------------------------------------------------
        # AMBULANCES
        # ---------------------------------------------------------

        self.ambulances = create_ambulances(
            fleet_size=self.config.fleet_size,
            dispatch_centers=self.dispatch_centers,
            random_seed=self.config.random_seed,
        )

        # ---------------------------------------------------------
        # GENERATORS
        # ---------------------------------------------------------

        self.emergency_generator = EmergencyGenerator(
            self.zones,
            self.config,
        )

        self.telemetry_generator = TelemetryGenerator(
            random_seed=self.config.random_seed
        )

        self.hospital_capacity_generator = (
            HospitalCapacityGenerator(
                random_seed=self.config.random_seed
            )
        )

        # ---------------------------------------------------------
        # ENGINES
        # ---------------------------------------------------------

        self.dispatch_engine = DispatchEngine(
            self.ambulances,
            self.dispatch_centers,
        )

        self.movement_engine = MovementEngine(
            self.config
        )

        # ---------------------------------------------------------
        # EVENT STORAGE
        # ---------------------------------------------------------

        self.events = {
            "ambulance-telemetry": [],
            "emergency-events": [],
            "dispatch-events": [],
            "hospital-capacity": [],
        }

        # Active incident assignments.
        #
        # incident_id -> ambulance_id
        self.active_assignments = {}

        # incident_id -> hospital_id
        self.incident_hospitals = {}

        # incident_id -> current lifecycle state
        self.incident_states = {}

        # ---------------------------------------------------------
        # SIMULATION CLOCK
        # ---------------------------------------------------------

        self.simulation_time = datetime.now(
            timezone.utc
        )

        self.running = False

    # =============================================================
    # UTILITY
    # =============================================================

    def _timestamp(self):
        """
        Return the current simulation timestamp in ISO format.
        """

        return self.simulation_time.isoformat().replace(
            "+00:00",
            "Z",
        )

    def _advance_time(self, seconds):
        """
        Advance the synthetic simulation clock.
        """

        if seconds < 0:
            raise ValueError(
                "seconds cannot be negative."
            )

        self.simulation_time += timedelta(
            seconds=seconds
        )

    def _find_ambulance(self, ambulance_id):
        for ambulance in self.ambulances:
            if ambulance.ambulance_id == ambulance_id:
                return ambulance

        return None

    def _find_hospital(self, hospital_id):
        for hospital in self.hospitals:
            if hospital.hospital_id == hospital_id:
                return hospital

        return None

    # =============================================================
    # EVENT STORAGE
    # =============================================================

    def _store_event(self, event_type, event):
        """
        Validate an event through EventFactory and store it.

        This guarantees that events leaving the simulation
        engine satisfy the Phase 2 event contracts.
        """

        validated_event = EventFactory.create_event(
            event_type,
            event,
        )

        self.events[event_type].append(
            validated_event
        )

        if self.kafka_publisher is not None:
            self.kafka_publisher.publish(
                event_type=event_type,
                event=validated_event,
            )

        return validated_event

    # =============================================================
    # P2.11-B
    # =============================================================

    def process_emergency(self, event_timestamp=None):
        """
        Generate one emergency and attempt dispatch.
        """

        timestamp = (
            event_timestamp
            if event_timestamp is not None
            else self._timestamp()
        )

        incident = (
            self.emergency_generator.generate_incident()
        )

        # Store emergency event.
        emergency_event = {
            "event_id": f"INC-EVT-{incident.incident_id}",
            "event_timestamp": timestamp,
            "incident_id": incident.incident_id,
            "incident_type": incident.incident_type,
            "severity": incident.severity,
            "latitude": incident.latitude,
            "longitude": incident.longitude,
            "zone_id": incident.zone_id,
            "status": incident.status,
        }

        self._store_event(
            "emergency-events",
            emergency_event,
        )

        dispatch_event = (
            self.dispatch_engine.dispatch_incident(
                incident=incident,
                event_timestamp=timestamp,
            )
        )

        if dispatch_event is not None:
            self._store_event(
                "dispatch-events",
                dispatch_event,
            )

            self.active_assignments[
                incident.incident_id
            ] = dispatch_event.ambulance_id

        self.incident_states[
            incident.incident_id
        ] = incident.status

        return incident, dispatch_event

    # =============================================================
    # P2.11-C
    # =============================================================

    def start_ambulance_movement(
        self,
        incident,
        dispatch_event,
    ):
        """
        DISPATCHED -> EN_ROUTE_TO_SCENE
        """

        if incident is None:
            raise ValueError(
                "incident is required."
            )

        if dispatch_event is None:
            raise ValueError(
                "dispatch_event is required."
            )

        ambulance = self._find_ambulance(
            dispatch_event.ambulance_id
        )

        if ambulance is None:
            raise ValueError(
                f"Ambulance {dispatch_event.ambulance_id} "
                "was not found."
            )

        if ambulance.status != "DISPATCHED":
            raise ValueError(
                f"Ambulance {ambulance.ambulance_id} "
                "must be DISPATCHED before movement starts."
            )

        if incident.status != "REPORTED":
            raise ValueError(
                f"Incident {incident.incident_id} "
                "must be REPORTED before movement starts."
            )

        incident.status = "DISPATCHED"

        state_machine = AmbulanceStateMachine(
            ambulance
        )

        state_machine.transition_to(
            "EN_ROUTE_TO_SCENE"
        )

        return ambulance

    def move_ambulance_to_scene(
        self,
        ambulance,
        incident,
    ):
        """
        Move ambulance one step toward incident.
        """

        if ambulance is None:
            raise ValueError(
                "ambulance is required."
            )

        if incident is None:
            raise ValueError(
                "incident is required."
            )

        if ambulance.status != "EN_ROUTE_TO_SCENE":
            raise ValueError(
                f"Ambulance {ambulance.ambulance_id} "
                "must be EN_ROUTE_TO_SCENE."
            )

        return self.movement_engine.move_toward(
            ambulance=ambulance,
            target_latitude=incident.latitude,
            target_longitude=incident.longitude,
        )

    # =============================================================
    # P2.11-D
    # =============================================================

    def check_scene_arrival(
        self,
        ambulance,
        incident,
    ):
        """
        Detect arrival at emergency scene.

        EN_ROUTE_TO_SCENE
                ↓
        ARRIVED_AT_SCENE
        """

        if ambulance is None:
            raise ValueError(
                "ambulance is required."
            )

        if incident is None:
            raise ValueError(
                "incident is required."
            )

        if ambulance.status != "EN_ROUTE_TO_SCENE":
            raise ValueError(
                f"Ambulance {ambulance.ambulance_id} "
                "must be EN_ROUTE_TO_SCENE."
            )

        if incident.status != "DISPATCHED":
            raise ValueError(
                f"Incident {incident.incident_id} "
                "must be DISPATCHED."
            )

        arrived = self.movement_engine.has_arrived(
            ambulance=ambulance,
            target_latitude=incident.latitude,
            target_longitude=incident.longitude,
        )

        if not arrived:
            return False

        state_machine = AmbulanceStateMachine(
            ambulance
        )

        state_machine.transition_to(
            "ARRIVED_AT_SCENE"
        )

        incident.status = "AMBULANCE_ARRIVED"

        self.incident_states[
            incident.incident_id
        ] = incident.status

        return True

    def move_ambulance_until_scene_arrival(
        self,
        ambulance,
        incident,
        max_steps=1000,
    ):
        """
        Move ambulance until it reaches the scene.
        """

        if max_steps <= 0:
            raise ValueError(
                "max_steps must be greater than zero."
            )

        steps = 0

        while steps < max_steps:

            if self.check_scene_arrival(
                ambulance,
                incident,
            ):
                return steps

            self.move_ambulance_to_scene(
                ambulance,
                incident,
            )

            steps += 1

        raise RuntimeError(
            f"Ambulance {ambulance.ambulance_id} "
            "did not reach the scene within "
            f"{max_steps} steps."
        )

    # =============================================================
    # P2.11-E
    # SCENE -> PATIENT -> HOSPITAL
    # =============================================================

    def pickup_patient(
        self,
        ambulance,
        incident,
        event_timestamp=None,
    ):
        """
        Simulate patient pickup.

        ARRIVED_AT_SCENE
                ↓
        PATIENT_ONBOARD

        Incident:

        AMBULANCE_ARRIVED
                ↓
        PATIENT_TRANSPORT
        """

        if ambulance.status != "ARRIVED_AT_SCENE":
            raise ValueError(
                f"Ambulance {ambulance.ambulance_id} "
                "must be ARRIVED_AT_SCENE."
            )

        if incident.status != "AMBULANCE_ARRIVED":
            raise ValueError(
                f"Incident {incident.incident_id} "
                "must be AMBULANCE_ARRIVED."
            )

        state_machine = AmbulanceStateMachine(
            ambulance
        )

        state_machine.transition_to(
            "PATIENT_ONBOARD"
        )

        incident.status = "PATIENT_TRANSPORT"

        self.incident_states[
            incident.incident_id
        ] = incident.status

        return ambulance

    def select_hospital(
        self,
        ambulance,
    ):
        """
        Select the nearest hospital with available
        emergency capacity.

        Only synthetic hospital capacity is considered.
        """

        available_hospitals = [
            hospital
            for hospital in self.hospitals
            if hospital.emergency_beds_available > 0
        ]

        if not available_hospitals:
            return None

        return min(
            available_hospitals,
            key=lambda hospital:
                self.movement_engine.calculate_distance_to_target(
                    ambulance,
                    hospital.latitude,
                    hospital.longitude,
                )
        )

    def start_hospital_transport(
        self,
        ambulance,
        incident,
        hospital,
    ):
        """
        PATIENT_ONBOARD
                ↓
        EN_ROUTE_TO_HOSPITAL
        """

        if ambulance.status != "PATIENT_ONBOARD":
            raise ValueError(
                f"Ambulance {ambulance.ambulance_id} "
                "must be PATIENT_ONBOARD."
            )

        if incident.status != "PATIENT_TRANSPORT":
            raise ValueError(
                f"Incident {incident.incident_id} "
                "must be PATIENT_TRANSPORT."
            )

        if hospital is None:
            raise ValueError(
                "hospital is required."
            )

        state_machine = AmbulanceStateMachine(
            ambulance
        )

        state_machine.transition_to(
            "EN_ROUTE_TO_HOSPITAL"
        )

        self.incident_hospitals[
            incident.incident_id
        ] = hospital.hospital_id

        return hospital

    def move_ambulance_to_hospital(
        self,
        ambulance,
        hospital,
    ):
        """
        Move ambulance one simulation step toward hospital.
        """

        if ambulance.status != "EN_ROUTE_TO_HOSPITAL":
            raise ValueError(
                f"Ambulance {ambulance.ambulance_id} "
                "must be EN_ROUTE_TO_HOSPITAL."
            )

        return self.movement_engine.move_toward(
            ambulance=ambulance,
            target_latitude=hospital.latitude,
            target_longitude=hospital.longitude,
        )

    def check_hospital_arrival(
        self,
        ambulance,
        incident,
        hospital,
    ):
        """
        Detect hospital arrival.

        EN_ROUTE_TO_HOSPITAL
                ↓
        AT_HOSPITAL

        Incident:

        PATIENT_TRANSPORT
                ↓
        HOSPITAL_ARRIVED
        """

        if ambulance.status != "EN_ROUTE_TO_HOSPITAL":
            raise ValueError(
                f"Ambulance {ambulance.ambulance_id} "
                "must be EN_ROUTE_TO_HOSPITAL."
            )

        arrived = self.movement_engine.has_arrived(
            ambulance=ambulance,
            target_latitude=hospital.latitude,
            target_longitude=hospital.longitude,
        )

        if not arrived:
            return False

        state_machine = AmbulanceStateMachine(
            ambulance
        )

        state_machine.transition_to(
            "AT_HOSPITAL"
        )

        incident.status = "HOSPITAL_ARRIVED"

        # Occupy one emergency bed.
        if hospital.emergency_beds_available > 0:
            hospital.emergency_beds_available -= 1

        self.incident_states[
            incident.incident_id
        ] = incident.status

        return True

    def complete_hospital_visit(
        self,
        ambulance,
        incident,
        hospital,
    ):
        """
        Complete the simulated hospital visit.

        AT_HOSPITAL
                ↓
        RETURNING

        Incident:

        HOSPITAL_ARRIVED
                ↓
        CLOSED
        """

        if ambulance.status != "AT_HOSPITAL":
            raise ValueError(
                f"Ambulance {ambulance.ambulance_id} "
                "must be AT_HOSPITAL."
            )

        if incident.status != "HOSPITAL_ARRIVED":
            raise ValueError(
                f"Incident {incident.incident_id} "
                "must be HOSPITAL_ARRIVED."
            )

        state_machine = AmbulanceStateMachine(
            ambulance
        )

        state_machine.transition_to(
            "RETURNING"
        )

        incident.status = "CLOSED"

        self.incident_states[
            incident.incident_id
        ] = incident.status

        return ambulance

    def return_ambulance_to_service(
        self,
        ambulance,
        incident=None,
    ):
        """
        RETURNING -> AVAILABLE
        """

        if ambulance.status != "RETURNING":
            raise ValueError(
                f"Ambulance {ambulance.ambulance_id} "
                "must be RETURNING."
            )

        # Return to home station.
        home_station = next(
            (
                center
                for center in self.dispatch_centers
                if center.dispatch_center_id
                == ambulance.home_station_id
            ),
            None,
        )

        if home_station is not None:
            ambulance.latitude = home_station.latitude
            ambulance.longitude = home_station.longitude

        state_machine = AmbulanceStateMachine(
            ambulance
        )

        state_machine.transition_to(
            "AVAILABLE"
        )

        if incident is not None:
            self.active_assignments.pop(
                incident.incident_id,
                None,
            )

        return ambulance

    # =============================================================
    # P2.11-E — COMPLETE SINGLE JOURNEY
    # =============================================================

    def complete_incident_journey(
        self,
        incident,
        dispatch_event,
    ):
        """
        Run one complete deterministic emergency journey.

        Emergency
            ↓
        Dispatch
            ↓
        Scene
            ↓
        Patient pickup
            ↓
        Hospital
            ↓
        Return
            ↓
        Available

        Returns the final ambulance.
        """

        ambulance = self.start_ambulance_movement(
            incident,
            dispatch_event,
        )

        # Scene journey.
        self.move_ambulance_until_scene_arrival(
            ambulance,
            incident,
        )

        # Patient pickup.
        self.pickup_patient(
            ambulance,
            incident,
        )

        # Hospital selection.
        hospital = self.select_hospital(
            ambulance
        )

        if hospital is None:
            raise RuntimeError(
                "No hospital has available emergency capacity."
            )

        # Hospital transport.
        self.start_hospital_transport(
            ambulance,
            incident,
            hospital,
        )

        # Hospital journey.
        hospital_steps = 0

        while hospital_steps < 1000:

            if self.check_hospital_arrival(
                ambulance,
                incident,
                hospital,
            ):
                break

            self.move_ambulance_to_hospital(
                ambulance,
                hospital,
            )

            hospital_steps += 1

        else:
            raise RuntimeError(
                f"Ambulance {ambulance.ambulance_id} "
                "did not reach hospital within "
                "1000 movement steps."
            )

        # Complete hospital visit.
        self.complete_hospital_visit(
            ambulance,
            incident,
            hospital,
        )

        # Return to service.
        self.return_ambulance_to_service(
            ambulance,
            incident,
        )

        return ambulance

    # =============================================================
    # P2.11-F — TELEMETRY
    # =============================================================

    def generate_telemetry(self):
        """
        Generate telemetry for every ambulance.

        Telemetry uses the ambulance's current GPS position
        and current operational status.
        """

        generated_events = []

        timestamp = self._timestamp()

        for ambulance in self.ambulances:

            telemetry = (
                self.telemetry_generator.generate_telemetry(
                    ambulance=ambulance,
                    event_timestamp=timestamp,
                )
            )

            event = self._store_event(
                "ambulance-telemetry",
                telemetry,
            )

            generated_events.append(event)

        return generated_events

    # =============================================================
    # P2.11-F — HOSPITAL CAPACITY
    # =============================================================

    def update_hospital_capacity(self):
        """
        Generate capacity events for all hospitals.
        """

        generated_events = []

        timestamp = self._timestamp()

        for hospital in self.hospitals:

            event = (
                self.hospital_capacity_generator.update_capacity(
                    hospital=hospital,
                    event_timestamp=timestamp,
                )
            )

            validated_event = self._store_event(
                "hospital-capacity",
                event,
            )

            generated_events.append(
                validated_event
            )

        return generated_events

    # =============================================================
    # P2.11-F — CONTINUOUS SIMULATION
    # =============================================================

    def run_once(self):
        """
        Execute one fast simulation cycle.

        This method is used by:
            - unit tests
            - integration tests
            - scale/performance tests
            - deterministic finite-cycle execution

        It intentionally does NOT use wall-clock scheduling.
        """

        timestamp = self._timestamp()

        incident, dispatch_event = self.process_emergency(
            event_timestamp=timestamp
        )

        if dispatch_event is not None:

            ambulance = self.start_ambulance_movement(
                incident,
                dispatch_event,
            )

            # One movement step.
            self.move_ambulance_to_scene(
                ambulance,
                incident,
            )

            # Check whether the ambulance has reached
            # the emergency scene.
            self.check_scene_arrival(
                ambulance,
                incident,
            )

        telemetry_events = self.generate_telemetry()

        hospital_events = self.update_hospital_capacity()

        return {
            "incident": incident,
            "dispatch_event": dispatch_event,
            "telemetry_events": telemetry_events,
            "hospital_events": hospital_events,
        }

    # =============================================================
    # CONTINUOUS RUNTIME SCHEDULER
    # =============================================================

    def run(
        self,
        cycles=None,
        max_cycles=None,
    ):
        """
        Run the simulation engine.

        ------------------------------------------------------------
        MODE 1 — FINITE / FAST
        ------------------------------------------------------------

        run(cycles=N)

        Used for:

            - unit testing
            - integration testing
            - deterministic testing
            - performance benchmarking

        No wall-clock waiting is performed.

        ------------------------------------------------------------
        MODE 2 — CONTINUOUS / REAL-TIME
        ------------------------------------------------------------

        run(cycles=None)

        Uses the configured wall-clock intervals:

            emergency_interval_seconds
            telemetry_interval_seconds
            hospital_update_interval_seconds

        simulation_speed controls the relationship between
        wall-clock time and simulated time.

        Example:

            simulation_speed = 1.0
                1 real second = 1 simulated second

            simulation_speed = 2.0
                1 real second = 2 simulated seconds

            simulation_speed = 0.5
                1 real second = 0.5 simulated seconds

        ------------------------------------------------------------
        SAFETY LIMIT
        ------------------------------------------------------------

        max_cycles can be supplied to stop continuous execution
        after a specified number of emergency cycles.
        """

        # ---------------------------------------------------------
        # VALIDATION
        # ---------------------------------------------------------

        if cycles is not None and cycles <= 0:
            raise ValueError(
                "cycles must be greater than zero."
            )

        if max_cycles is not None and max_cycles <= 0:
            raise ValueError(
                "max_cycles must be greater than zero."
            )

        results = []

        self.running = True

        try:

            # =====================================================
            # MODE 1 — FAST FINITE-CYCLE EXECUTION
            # =====================================================

            if cycles is not None:

                cycle_count = 0

                while self.running:

                    if cycle_count >= cycles:
                        break

                    if (
                        max_cycles is not None
                        and cycle_count >= max_cycles
                    ):
                        break

                    result = self.run_once()

                    results.append(result)

                    cycle_count += 1

                    # Advance synthetic time using the configured
                    # emergency interval.
                    self._advance_time(
                        self.config.emergency_interval_seconds
                    )

                return results

            # =====================================================
            # MODE 2 — CONTINUOUS WALL-CLOCK EXECUTION
            # =====================================================

            speed = self.config.simulation_speed

            emergency_interval = (
                self.config.emergency_interval_seconds
                / speed
            )

            telemetry_interval = (
                self.config.telemetry_interval_seconds
                / speed
            )

            hospital_interval = (
                self.config.hospital_update_interval_seconds
                / speed
            )

            # -----------------------------------------------------
            # Wall-clock scheduler
            # -----------------------------------------------------

            start_wall_time = time.monotonic()

            next_emergency = (
                start_wall_time + emergency_interval
            )

            next_telemetry = (
                start_wall_time + telemetry_interval
            )

            next_hospital_update = (
                start_wall_time + hospital_interval
            )

            cycle_count = 0

            last_wall_time = start_wall_time

            # -----------------------------------------------------
            # Continuous loop
            # -----------------------------------------------------

            while self.running:

                current_wall_time = time.monotonic()

                # -------------------------------------------------
                # Advance synthetic simulation clock.
                # -------------------------------------------------

                wall_elapsed = (
                    current_wall_time - last_wall_time
                )

                if wall_elapsed > 0:

                    self._advance_time(
                        wall_elapsed * speed
                    )

                last_wall_time = current_wall_time

                # -------------------------------------------------
                # EMERGENCY SCHEDULING
                # -------------------------------------------------

                if current_wall_time >= next_emergency:

                    timestamp = self._timestamp()

                    incident, dispatch_event = (
                        self.process_emergency(
                            event_timestamp=timestamp
                        )
                    )

                    if dispatch_event is not None:

                        ambulance = (
                            self.start_ambulance_movement(
                                incident,
                                dispatch_event,
                            )
                        )

                        self.move_ambulance_to_scene(
                            ambulance,
                            incident,
                        )

                        self.check_scene_arrival(
                            ambulance,
                            incident,
                        )

                    results.append(
                        {
                            "event_type": "emergency-cycle",
                            "incident": incident,
                            "dispatch_event": dispatch_event,
                        }
                    )

                    cycle_count += 1

                    # -------------------------------------------------
                    # Schedule the NEXT emergency exactly one interval
                    # after the previous scheduled emergency.
                    #
                    # This prevents duplicate emergency generation
                    # during the same scheduler iteration.
                    # -------------------------------------------------

                    next_emergency += emergency_interval

                    # If the process was delayed significantly,
                    # skip missed slots instead of generating a
                    # burst of historical events.
                    if (
                        next_emergency
                        <= current_wall_time
                    ):
                        missed_intervals = int(
                            (
                                current_wall_time
                                - next_emergency
                            )
                            // emergency_interval
                        ) + 1

                        next_emergency += (
                            missed_intervals
                            * emergency_interval
                        )

                # -------------------------------------------------
                # TELEMETRY SCHEDULING
                # -------------------------------------------------

                if current_wall_time >= next_telemetry:

                    telemetry_events = (
                        self.generate_telemetry()
                    )

                    results.append(
                        {
                            "event_type": "telemetry",
                            "telemetry_events": (
                                telemetry_events
                            ),
                        }
                    )

                    next_telemetry += telemetry_interval

                    # Skip missed telemetry slots rather than
                    # generating a burst.
                    if (
                        next_telemetry
                        <= current_wall_time
                    ):
                        missed_intervals = int(
                            (
                                current_wall_time
                                - next_telemetry
                            )
                            // telemetry_interval
                        ) + 1

                        next_telemetry += (
                            missed_intervals
                            * telemetry_interval
                        )

                # -------------------------------------------------
                # HOSPITAL CAPACITY SCHEDULING
                # -------------------------------------------------

                if (
                    current_wall_time
                    >= next_hospital_update
                ):

                    hospital_events = (
                        self.update_hospital_capacity()
                    )

                    results.append(
                        {
                            "event_type": "hospital-capacity",
                            "hospital_events": (
                                hospital_events
                            ),
                        }
                    )

                    next_hospital_update += (
                        hospital_interval
                    )

                    # Skip missed hospital slots rather than
                    # generating a burst.
                    if (
                        next_hospital_update
                        <= current_wall_time
                    ):
                        missed_intervals = int(
                            (
                                current_wall_time
                                - next_hospital_update
                            )
                            // hospital_interval
                        ) + 1

                        next_hospital_update += (
                            missed_intervals
                            * hospital_interval
                        )

                # -------------------------------------------------
                # MAX CYCLE SAFETY LIMIT
                # -------------------------------------------------

                if (
                    max_cycles is not None
                    and cycle_count >= max_cycles
                ):
                    break

                # -------------------------------------------------
                # WAIT FOR THE NEXT SCHEDULED EVENT
                #
                # This is critical.
                #
                # The scheduler does not continuously execute
                # the simulation loop at CPU speed.
                # -------------------------------------------------

                next_event_time = min(
                    next_emergency,
                    next_telemetry,
                    next_hospital_update,
                )

                sleep_time = (
                    next_event_time
                    - time.monotonic()
                )

                if sleep_time > 0:

                    # Wake at most every 100 ms so stop()
                    # remains responsive.
                    time.sleep(
                        min(sleep_time, 0.1)
                    )

        finally:

            self.running = False

        return results

    # =============================================================
    # STOP SIMULATION
    # =============================================================

    def stop(self):
        """
        Request the continuous simulation loop to stop.

        The running loop checks this flag and exits cleanly.
        """

        self.running = False

    # =============================================================
    # CONFIGURATION VALIDATION
    # =============================================================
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
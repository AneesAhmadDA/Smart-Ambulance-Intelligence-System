from datetime import date

from simulator.engine.ambulance_engine import (
    AmbulanceStateMachine,
)
from simulator.models.ambulance import Ambulance


def create_test_ambulance() -> Ambulance:
    """
    Create a simple ambulance for state-machine testing.
    """

    return Ambulance(
        ambulance_id="AMB-TEST-001",
        registration_no="AMB-REG-TEST-001",
        ambulance_type="BASIC",
        home_station_id="DC-01",
        zone_id="ZONE-01",
        status="AVAILABLE",
        service_start_date=date(2024, 1, 1),
        latitude=34.0142,
        longitude=71.5762,
    )


# ---------------------------------------------------------
# Test 1: Initial state
# ---------------------------------------------------------

ambulance = create_test_ambulance()
state_machine = AmbulanceStateMachine(ambulance)

assert state_machine.current_status == "AVAILABLE"

print("Initial state validation passed.")


# ---------------------------------------------------------
# Test 2: Valid complete lifecycle
# ---------------------------------------------------------

valid_lifecycle = [
    "DISPATCHED",
    "EN_ROUTE_TO_SCENE",
    "ARRIVED_AT_SCENE",
    "PATIENT_ONBOARD",
    "EN_ROUTE_TO_HOSPITAL",
    "AT_HOSPITAL",
    "RETURNING",
    "AVAILABLE",
]

for next_status in valid_lifecycle:

    assert state_machine.can_transition_to(next_status)

    state_machine.transition_to(next_status)

    assert state_machine.current_status == next_status

    print(
        f"Valid transition passed: "
        f"ambulance is now {next_status}"
    )


# ---------------------------------------------------------
# Test 3: AVAILABLE → OUT_OF_SERVICE
# ---------------------------------------------------------

ambulance = create_test_ambulance()
state_machine = AmbulanceStateMachine(ambulance)

assert state_machine.can_transition_to("OUT_OF_SERVICE")

state_machine.transition_to("OUT_OF_SERVICE")

assert state_machine.current_status == "OUT_OF_SERVICE"

print("AVAILABLE -> OUT_OF_SERVICE transition passed.")


# ---------------------------------------------------------
# Test 4: Invalid transition
# AVAILABLE → PATIENT_ONBOARD
# ---------------------------------------------------------

ambulance = create_test_ambulance()
state_machine = AmbulanceStateMachine(ambulance)

assert not state_machine.can_transition_to("PATIENT_ONBOARD")

try:

    state_machine.transition_to("PATIENT_ONBOARD")

    raise AssertionError(
        "Invalid AVAILABLE -> PATIENT_ONBOARD transition "
        "was not rejected."
    )

except ValueError:

    assert state_machine.current_status == "AVAILABLE"

    print(
        "Invalid AVAILABLE -> PATIENT_ONBOARD "
        "transition rejected correctly."
    )


# ---------------------------------------------------------
# Test 5: Invalid transition
# EN_ROUTE_TO_SCENE → AT_HOSPITAL
# ---------------------------------------------------------

ambulance = create_test_ambulance()
state_machine = AmbulanceStateMachine(ambulance)

state_machine.transition_to("DISPATCHED")
state_machine.transition_to("EN_ROUTE_TO_SCENE")

assert not state_machine.can_transition_to("AT_HOSPITAL")

try:

    state_machine.transition_to("AT_HOSPITAL")

    raise AssertionError(
        "Invalid EN_ROUTE_TO_SCENE -> AT_HOSPITAL "
        "transition was not rejected."
    )

except ValueError:

    assert state_machine.current_status == "EN_ROUTE_TO_SCENE"

    print(
        "Invalid EN_ROUTE_TO_SCENE -> AT_HOSPITAL "
        "transition rejected correctly."
    )


# ---------------------------------------------------------
# Test 6: Invalid transition
# OUT_OF_SERVICE → AVAILABLE
# ---------------------------------------------------------

ambulance = create_test_ambulance()
state_machine = AmbulanceStateMachine(ambulance)

state_machine.transition_to("OUT_OF_SERVICE")

assert not state_machine.can_transition_to("AVAILABLE")

try:

    state_machine.transition_to("AVAILABLE")

    raise AssertionError(
        "Invalid OUT_OF_SERVICE -> AVAILABLE "
        "transition was not rejected."
    )

except ValueError:

    assert state_machine.current_status == "OUT_OF_SERVICE"

    print(
        "Invalid OUT_OF_SERVICE -> AVAILABLE "
        "transition rejected correctly."
    )


# ---------------------------------------------------------
# Test 7: Unknown status
# ---------------------------------------------------------

ambulance = create_test_ambulance()
state_machine = AmbulanceStateMachine(ambulance)

assert not state_machine.can_transition_to("UNKNOWN_STATUS")

try:

    state_machine.transition_to("UNKNOWN_STATUS")

    raise AssertionError(
        "Unknown ambulance status was not rejected."
    )

except ValueError:

    assert state_machine.current_status == "AVAILABLE"

    print("Unknown status validation passed.")


# ---------------------------------------------------------
# Final result
# ---------------------------------------------------------

print("\nAmbulance State Machine validation passed.")
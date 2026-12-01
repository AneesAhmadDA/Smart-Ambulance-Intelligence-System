from simulator.config.simulation_config import SimulationConfig
from simulator.engine.movement_engine import MovementEngine
from simulator.models.ambulance import create_ambulances
from simulator.models.dispatch_center import create_dispatch_centers
from simulator.models.zone import create_zones


# ---------------------------------------------------------
# Setup
# ---------------------------------------------------------

zones = create_zones()

dispatch_centers = create_dispatch_centers(
    zones
)

ambulances = create_ambulances(
    fleet_size=100,
    dispatch_centers=dispatch_centers,
    random_seed=42,
)

config = SimulationConfig(
    movement_step_km=0.5,
    arrival_threshold_km=0.1,
)

movement_engine = MovementEngine(
    config=config
)


# ---------------------------------------------------------
# Test 1: Select an ambulance
# ---------------------------------------------------------

ambulance = ambulances[0]

print("Initial ambulance position:")

print(
    f"Latitude: {ambulance.latitude}"
)

print(
    f"Longitude: {ambulance.longitude}"
)


# ---------------------------------------------------------
# Test 2: Define target
# ---------------------------------------------------------

target_latitude = ambulance.latitude + 0.01
target_longitude = ambulance.longitude + 0.01

initial_distance = (
    movement_engine.calculate_distance_to_target(
        ambulance,
        target_latitude,
        target_longitude,
    )
)

print("\nTarget position:")

print(
    f"Latitude: {target_latitude}"
)

print(
    f"Longitude: {target_longitude}"
)

print(
    f"\nInitial distance: "
    f"{initial_distance:.3f} km"
)

assert initial_distance > 0

print("Distance calculation passed.")


# ---------------------------------------------------------
# Test 3: Move ambulance
# ---------------------------------------------------------

previous_distance = initial_distance

remaining_distance = (
    movement_engine.move_toward(
        ambulance,
        target_latitude,
        target_longitude,
    )
)

print(
    f"\nDistance after first movement: "
    f"{remaining_distance:.3f} km"
)

assert remaining_distance < previous_distance

print("Progressive movement passed.")


# ---------------------------------------------------------
# Test 4: Verify GPS changed
# ---------------------------------------------------------

assert (
    ambulance.latitude
    != target_latitude
)

assert (
    ambulance.longitude
    != target_longitude
)

print("GPS position update passed.")


# ---------------------------------------------------------
# Test 5: Repeated movement
# ---------------------------------------------------------

movement_count = 1

while not movement_engine.has_arrived(
    ambulance,
    target_latitude,
    target_longitude,
):
    remaining_distance = (
        movement_engine.move_toward(
            ambulance,
            target_latitude,
            target_longitude,
        )
    )

    movement_count += 1

    if movement_count > 100:
        raise AssertionError(
            "Ambulance did not reach target "
            "within 100 movement steps."
        )

print(
    f"\nAmbulance reached target after "
    f"{movement_count} movement steps."
)

print("Arrival detection passed.")


# ---------------------------------------------------------
# Test 6: Final position
# ---------------------------------------------------------

final_distance = (
    movement_engine.calculate_distance_to_target(
        ambulance,
        target_latitude,
        target_longitude,
    )
)

print(
    f"Final distance to target: "
    f"{final_distance:.6f} km"
)

assert final_distance == 0.0

assert ambulance.latitude == target_latitude

assert ambulance.longitude == target_longitude

print("Final GPS position validation passed.")


# ---------------------------------------------------------
# Test 7: Already-at-target behavior
# ---------------------------------------------------------

remaining_distance = (
    movement_engine.move_toward(
        ambulance,
        target_latitude,
        target_longitude,
    )
)

assert remaining_distance == 0.0

print("Already-at-target handling passed.")


# ---------------------------------------------------------
# Test 8: Configuration validation
# ---------------------------------------------------------

try:
    MovementEngine(
        SimulationConfig(
            movement_step_km=0
        )
    )

    raise AssertionError(
        "Invalid movement_step_km was accepted."
    )

except ValueError:
    print(
        "Invalid movement step validation passed."
    )


try:
    MovementEngine(
        SimulationConfig(
            arrival_threshold_km=0
        )
    )

    raise AssertionError(
        "Invalid arrival_threshold_km was accepted."
    )

except ValueError:
    print(
        "Invalid arrival threshold validation passed."
    )


# ---------------------------------------------------------
# Final result
# ---------------------------------------------------------

print("\nMovement Engine validation passed.")
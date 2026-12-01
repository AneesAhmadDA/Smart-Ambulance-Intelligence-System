from simulator.config.simulation_config import SimulationConfig
from simulator.engine.dispatch_engine import DispatchEngine
from simulator.models.ambulance import create_ambulances
from simulator.models.dispatch_center import create_dispatch_centers
from simulator.models.incident import create_incident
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

config = SimulationConfig()


dispatch_engine = DispatchEngine(
    ambulances=ambulances,
    dispatch_centers=dispatch_centers,
)


# ---------------------------------------------------------
# Test 1: Create an incident
# ---------------------------------------------------------

incident = create_incident(
    incident_id="INC-10001",
    incident_type="TRAFFIC_ACCIDENT",
    severity="HIGH",
    latitude=34.0150,
    longitude=71.5750,
    zone_id="ZONE-01",
    zones=zones,
)

print("Incident:")
print(incident)


# ---------------------------------------------------------
# Test 2: Dispatch incident
# ---------------------------------------------------------

dispatch_event = dispatch_engine.dispatch_incident(
    incident=incident,
    event_timestamp="2026-09-16T15:21:10Z",
)

assert dispatch_event is not None

print("\nDispatch Event:")
print(dispatch_event)

print("\nDispatch event creation passed.")


# ---------------------------------------------------------
# Test 3: Validate dispatch event
# ---------------------------------------------------------

assert dispatch_event.event_id == "DSP-000001"

assert dispatch_event.incident_id == "INC-10001"

assert dispatch_event.event_type == "DISPATCHED"

assert dispatch_event.priority == "HIGH"

assert dispatch_event.ambulance_id.startswith(
    "AMB-"
)

assert dispatch_event.dispatch_center_id.startswith(
    "DC-"
)

print("Dispatch event validation passed.")


# ---------------------------------------------------------
# Test 4: Validate ambulance state
# ---------------------------------------------------------

selected_ambulance = next(
    ambulance
    for ambulance in ambulances
    if ambulance.ambulance_id
    == dispatch_event.ambulance_id
)

assert selected_ambulance.status == "DISPATCHED"

print("Ambulance state transition passed.")


# ---------------------------------------------------------
# Test 5: Ensure dispatched ambulance
#             is no longer available
# ---------------------------------------------------------

available_ambulances = [
    ambulance
    for ambulance in ambulances
    if ambulance.status == "AVAILABLE"
]

assert selected_ambulance not in available_ambulances

print("Available fleet update passed.")


# ---------------------------------------------------------
# Test 6: Dispatch another incident
# ---------------------------------------------------------

incident_2 = create_incident(
    incident_id="INC-10002",
    incident_type="CARDIAC_EMERGENCY",
    severity="CRITICAL",
    latitude=34.0350,
    longitude=71.5750,
    zone_id="ZONE-02",
    zones=zones,
)

dispatch_event_2 = dispatch_engine.dispatch_incident(
    incident=incident_2,
    event_timestamp="2026-09-16T15:22:10Z",
)

assert dispatch_event_2 is not None

assert dispatch_event_2.event_id == "DSP-000002"

assert dispatch_event_2.incident_id == "INC-10002"

assert dispatch_event_2.priority == "CRITICAL"

print("Multiple dispatches passed.")


# ---------------------------------------------------------
# Test 7: No available ambulance scenario
# ---------------------------------------------------------

for ambulance in ambulances:
    ambulance.status = "OUT_OF_SERVICE"

incident_3 = create_incident(
    incident_id="INC-10003",
    incident_type="FIRE_INJURY",
    severity="HIGH",
    latitude=34.0150,
    longitude=71.5750,
    zone_id="ZONE-01",
    zones=zones,
)

dispatch_event_3 = dispatch_engine.dispatch_incident(
    incident=incident_3,
    event_timestamp="2026-09-16T15:23:10Z",
)

assert dispatch_event_3 is None

print("No-available-ambulance handling passed.")


# ---------------------------------------------------------
# Final result
# ---------------------------------------------------------

print("\nDispatch Engine validation passed.")
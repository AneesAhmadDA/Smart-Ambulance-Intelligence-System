from simulator.models.zone import create_zones
from simulator.models.dispatch_center import create_dispatch_centers
from simulator.models.ambulance import create_ambulances


# Create zones
zones = create_zones()

# Create dispatch centers
dispatch_centers = create_dispatch_centers(zones)

# Create ambulance fleet
ambulances = create_ambulances(
    fleet_size=100,
    dispatch_centers=dispatch_centers,
)


print("Number of zones:", len(zones))
print("Number of dispatch centers:", len(dispatch_centers))
print("Number of ambulances:", len(ambulances))

print("\nDispatch Centers:")
for center in dispatch_centers:
    print(center)

print("\nFirst 10 Ambulances:")
for ambulance in ambulances[:10]:
    print(ambulance)

print("\nZone Distribution:")

for zone in zones:
    count = sum(
        1
        for ambulance in ambulances
        if ambulance.zone_id == zone.zone_id
    )

    print(f"{zone.zone_id}: {count} ambulances")


# Basic validation
assert len(dispatch_centers) == 6
assert len(ambulances) == 100

# Unique ambulance IDs
ambulance_ids = [ambulance.ambulance_id for ambulance in ambulances]
assert len(ambulance_ids) == len(set(ambulance_ids))

# Unique registration numbers
registration_numbers = [
    ambulance.registration_no for ambulance in ambulances
]
assert len(registration_numbers) == len(set(registration_numbers))

# All ambulances should initially be AVAILABLE
assert all(
    ambulance.status == "AVAILABLE"
    for ambulance in ambulances
)

# Every ambulance must belong to a valid zone
zone_ids = {zone.zone_id for zone in zones}

assert all(
    ambulance.zone_id in zone_ids
    for ambulance in ambulances
)

# Every ambulance must have a valid home station
dispatch_center_ids = {
    center.dispatch_center_id
    for center in dispatch_centers
}

assert all(
    ambulance.home_station_id in dispatch_center_ids
    for ambulance in ambulances
)

# Test configurable fleet size
ambulances_500 = create_ambulances(
    fleet_size=500,
    dispatch_centers=dispatch_centers,
)

assert len(ambulances_500) == 500

print("\nValidation passed.")
print("100-ambulance fleet test passed.")
print("500-ambulance scalability test passed.")
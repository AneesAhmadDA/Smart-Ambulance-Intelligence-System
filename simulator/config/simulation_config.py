from dataclasses import dataclass


@dataclass
class SimulationConfig:
    fleet_size: int = 100
    hospital_count: int = 20
    zone_count: int = 6

    emergency_interval_seconds: float = 30.0
    telemetry_interval_seconds: float = 5.0
    hospital_update_interval_seconds: float = 60.0

    simulation_speed: float = 1.0

    high_priority_sla_minutes: int = 8
    critical_priority_sla_minutes: int = 6

    movement_step_km: float = 0.5
    arrival_threshold_km: float = 0.1
    

    random_seed: int = 42
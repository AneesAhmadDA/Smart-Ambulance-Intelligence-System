"""
Real-Time Emergency Response & Ambulance Intelligence Platform

Application entry point.

The simulation engine remains responsible for generating
validated synthetic events.

Kafka publishing is injected through KafkaEventPublisher.

Kafka bootstrap server is configurable so the same application
works in both environments:

    Windows/local:
        localhost:9092

    Docker:
        kafka:29092
"""

import argparse
import os

from simulator.config.simulation_config import SimulationConfig
from simulator.engine.simulation_engine import SimulationEngine
from simulator.kafka_publisher import KafkaEventPublisher


# ============================================================
# ARGUMENT PARSER
# ============================================================

def parse_arguments():
    """
    Parse command-line arguments for the simulator.
    """

    parser = argparse.ArgumentParser(
        description=(
            "Real-Time Emergency Response & "
            "Ambulance Intelligence Platform "
            "— Simulation Engine"
        )
    )

    parser.add_argument(
        "--fleet-size",
        type=int,
        default=100,
        help="Number of ambulances to simulate.",
    )

    parser.add_argument(
        "--cycles",
        type=int,
        default=None,
        help=(
            "Number of simulation cycles to execute. "
            "If omitted, the simulation runs continuously."
        ),
    )

    parser.add_argument(
        "--seed",
        type=int,
        default=42,
        help="Random seed for reproducible simulation behavior.",
    )

    parser.add_argument(
        "--speed",
        type=float,
        default=1.0,
        help="Simulation speed multiplier.",
    )

    return parser.parse_args()


# ============================================================
# CREATE CONFIGURATION
# ============================================================

def create_simulation_config(args):
    """
    Build the SimulationConfig from command-line arguments.
    """

    return SimulationConfig(
        fleet_size=args.fleet_size,
        random_seed=args.seed,
        simulation_speed=args.speed,
    )


# ============================================================
# START SIMULATION
# ============================================================

def start_simulation(args):
    """
    Create and run the SimulationEngine.

    Kafka publishing is injected into the engine so that
    event generation remains separate from infrastructure.
    """

    config = create_simulation_config(args)

    kafka_bootstrap_servers = os.getenv(
        "KAFKA_BOOTSTRAP_SERVERS",
        "localhost:9092",
    )

    publisher = KafkaEventPublisher(
        bootstrap_servers=kafka_bootstrap_servers
    )

    engine = SimulationEngine(
        config=config,
        kafka_publisher=publisher,
    )

    print()
    print("=" * 70)
    print(
        "REAL-TIME EMERGENCY RESPONSE & "
        "AMBULANCE INTELLIGENCE PLATFORM"
    )
    print("=" * 70)

    print(
        f"Fleet size       : {config.fleet_size}"
    )

    print(
        f"Hospital count   : {config.hospital_count}"
    )

    print(
        f"Zone count       : {config.zone_count}"
    )

    print(
        f"Simulation speed : {config.simulation_speed}x"
    )

    print(
        f"Random seed      : {config.random_seed}"
    )

    print(
        f"Kafka broker     : {kafka_bootstrap_servers}"
    )

    if args.cycles is None:
        print(
            "Execution mode   : CONTINUOUS"
        )
    else:
        print(
            f"Execution mode   : {args.cycles} cycles"
        )

    print()
    print(
        "Simulation starting..."
    )

    print(
        "Press Ctrl+C to stop."
    )

    print()

    try:

        engine.run(
            cycles=args.cycles
        )

    except KeyboardInterrupt:

        print()
        print(
            "Simulation interrupted by user."
        )

        engine.stop()

    finally:

        publisher.close()

        print()
        print(
            "Simulation stopped."
        )


# ============================================================
# MAIN
# ============================================================

def main():
    """
    Application entry point.
    """

    args = parse_arguments()

    start_simulation(
        args
    )


if __name__ == "__main__":
    main()
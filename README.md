# Real-Time Emergency Response & Ambulance Intelligence Platform

### An End-to-End Big Data Engineering Project

An event-driven emergency-response intelligence platform built using modern Big Data Engineering technologies to simulate ambulance operations, process real-time operational events, perform historical analytics, and present actionable operational insights through interactive Power BI dashboards.

---

## 1. Project Overview

The **Real-Time Emergency Response & Ambulance Intelligence Platform** demonstrates how modern data engineering technologies can be integrated to process emergency-response information through real-time streaming and historical batch-processing pipelines.

The platform simulates an emergency-response environment involving ambulances, emergency incidents, dispatch operations, geographical zones, and hospital capacity.

Its primary objective is to establish a unified data-processing and analytical environment capable of providing visibility into:

- Ambulance availability and operational status.
- Emergency incidents and their geographical distribution.
- Ambulance telemetry and movement.
- Dispatch activities and incident lifecycles.
- Hospital emergency and ICU capacity.
- Historical operational patterns and geographical analytics.

The project combines an event simulation engine, distributed streaming infrastructure, historical data processing, workflow orchestration, a PostgreSQL serving layer, and Power BI visualisation.

**Important:** This is an engineering prototype that uses synthetic/simulated data. It is not connected to live government emergency services, actual ambulance GPS devices, or real hospital information systems. It is not a production emergency-dispatch system.

---

## 2. System Architecture

The platform follows two complementary processing paths: a real-time operational pipeline and a historical analytical pipeline.

### A. Real-Time Operational Pipeline

```text
Python Event Simulation
          |
          v
     Apache Kafka
          |
          v
Spark Structured Streaming
          |
          +-----------------------+
          |                       |
          v                       v
     HDFS / Parquet       PostgreSQL Operational
     Historical Storage         Serving
                                    |
                                    v
                                  Power BI
```

This pipeline continuously generates, ingests, and processes synthetic operational events.

Apache Kafka receives the event streams, while Spark Structured Streaming processes the incoming records and directs the results to historical HDFS storage and the PostgreSQL operational serving layer.

### B. Historical Analytical Pipeline

```text
       HDFS / Parquet
              |
              v
       PySpark Batch
        Processing
              |
              v
      Curated HDFS / Parquet
              |
              v
          Apache Hive
              |
              v
     PostgreSQL Staging
              |
              v
     PostgreSQL Gold Layer
          / Warehouse
              |
              v
      PostgreSQL Mart Views
              |
              v
           Power BI
```

Apache Airflow orchestrates the historical workflow, coordinating source validation, PySpark execution, curated-output validation, Hive checks, PostgreSQL loading, and final data validation.

Both operational and historical data support the reporting environment.

---

## 3. Technology Stack

| Technology | Purpose |
|---|---|
| Python | Synthetic emergency-response event generation |
| Docker | Containerisation and infrastructure management |
| Apache Kafka | Real-time event ingestion and streaming transport |
| Apache Spark Structured Streaming | Continuous processing of operational events |
| Hadoop HDFS | Distributed historical data storage |
| Apache Parquet | Columnar analytical storage format |
| PySpark | Historical ETL and analytical transformations |
| Apache Hive | SQL-based access to curated historical datasets |
| Apache Airflow | Historical workflow orchestration |
| PostgreSQL | Operational serving and analytical data warehouse |
| Microsoft Power BI | Interactive dashboards and business intelligence |

### Technology Versions

The development environment uses the following versions:

- Apache Kafka 4.3.1
- Apache Spark 3.5.8
- Hadoop 3.4.1
- Apache Hive 4.1.0
- Apache Airflow 3.3.2
- PostgreSQL 17
- Docker and Docker Compose

---

## 4. Synthetic Simulation Environment

The Python simulation engine generates controlled emergency-response events using a configurable synthetic environment.

| Entity | Simulation Configuration |
|---|---:|
| Ambulances | 100 |
| Hospitals | 20 |
| Geographical Zones | 6 |
| Dispatch Centres | 6 |
| Event Categories | 4 |

The simulation uses a configurable random seed, with 42 as the established default, to support reproducible test scenarios.

### Generated Event Categories

1. **Ambulance Telemetry:** Simulated GPS coordinates, speed, heading, fuel level, engine temperature, battery voltage, and operational status.
2. **Emergency Events:** Incident identifiers, incident types, severity, geographical coordinates, zones, and incident lifecycle information.
3. **Dispatch Events:** Ambulance assignments, dispatch states, incident references, and operational event timestamps.
4. **Hospital Capacity:** Emergency-bed availability, ICU capacity, and hospital-load status.

The simulation incorporates ambulance and incident state transitions to maintain coherent synthetic operational lifecycles.

The Haversine formula is used to calculate geographical distances between coordinates for nearest-ambulance selection and simulated movement.

These calculations represent geographic distance, not actual road-network routing or traffic-dependent travel time.

---

## 5. Apache Kafka Event Architecture

The platform uses four dedicated Kafka topics:

| Kafka Topic | Purpose |
|---|---|
| `ambulance-telemetry` | Ambulance location and telemetry events |
| `emergency-events` | Emergency incident events |
| `dispatch-events` | Ambulance dispatch and lifecycle events |
| `hospital-capacity` | Hospital emergency and ICU capacity updates |

Kafka acts as the event-streaming boundary between the Python simulation engine and downstream processing services.

---

## 6. Spark Structured Streaming

Apache Spark Structured Streaming processes the four incoming Kafka event streams through independent streaming queries.

The streaming application performs structured event processing, JSON parsing, schema-based validation, and persistent output operations.

Its responsibilities include:

- Processing ambulance telemetry.
- Processing emergency events.
- Processing dispatch events.
- Processing hospital-capacity updates.
- Writing event data to HDFS in Parquet format.
- Maintaining durable streaming checkpoints.
- Serving processed operational information through PostgreSQL.

The four streaming queries operate independently while contributing to the unified operational data environment.

---

## 7. Historical Batch Processing

The historical analytics pipeline transforms accumulated event data into curated analytical datasets.

PySpark performs the historical transformations, while Hive provides SQL access to the resulting datasets.

The curated analytical outputs include:

```text
/data/curated/emergency_analytics
/data/curated/ambulance_analytics
/data/curated/hospital_analytics
/data/curated/zone_analytics
/data/curated/kpi_summary
```

Apache Airflow orchestrates the historical processing workflow and its validation stages.

This architecture separates continuous operational processing from repeatable historical analytical workloads.

---

## 8. PostgreSQL Data Serving and Warehouse

PostgreSQL provides separate operational and historical analytical layers.

### Operational Schema

```text
operational.ambulance_current
operational.emergency_current
operational.hospital_current
```

### Historical Warehouse Schema

```text
warehouse.emergency_analytics
warehouse.ambulance_analytics_snapshot
warehouse.hospital_analytics_snapshot
warehouse.zone_analytics_snapshot
warehouse.kpi_summary
```

### Analytical Mart Views

```text
mart.v_ambulance_operations
mart.v_emergency_operations
mart.v_hospital_operations
mart.v_zone_analytics
mart.v_kpi_dashboard
```

The warehouse loading process uses SHA-256 record hashes for idempotency and conflict-aware merging to help prevent duplicate historical Gold records.

---

## 9. Power BI Dashboards

Microsoft Power BI provides the visual analytics layer of the platform.

The developed report includes the following pages:

1. **HOME** — Project overview and emergency-response environment.
2. **Command Center** — Consolidated operational monitoring.
3. **Ambulance Ops** — Fleet status, ambulance availability, and operational activity.
4. **EMERGENCY INTEL** — Emergency incident analytics and geographical patterns.
5. **HOSPITAL INTEL** — Hospital capacity and resource-load information.
6. **ZONE & EXEC** — Geographical analysis and executive-level insights.

The dashboards demonstrate how processed operational information and historical analytical datasets can be presented through an interactive business intelligence interface.

All dashboard information is based on synthetic project data.

---

## 10. Getting Started

### Prerequisites

The following tools are required for the development environment:

- Windows, Linux, or macOS.
- Docker Desktop or a compatible Docker Engine.
- Docker Compose.
- Python environment compatible with the simulator.
- Git.
- Microsoft Power BI Desktop for viewing the `.pbix` report, if included in the repository.

### Step 1: Clone the Repository

```bash
git clone <YOUR_GITHUB_REPOSITORY_URL>
```

Navigate into the project:

```bash
cd <REPOSITORY_DIRECTORY>
```

### Step 2: Start the Docker Infrastructure

From the project root:

```powershell
docker compose up -d
```

Check the service status:

```powershell
docker compose ps
```

### Step 3: Start the Python Simulation Engine

Activate the Python environment and install the dependencies specified by the project's dependency file.

From the project root, the simulator can be started using:

```powershell
python -m simulator.main
```

### Step 4: Start Spark Structured Streaming

Once Kafka and the supporting infrastructure are available, execute:

```powershell
docker exec ambulance-spark /opt/spark/bin/spark-submit /opt/ambulance-spark/applications/ambulance_streaming_app.py
```

### Step 5: Start Historical Processing

The historical pipeline is orchestrated using the Airflow DAG:

```text
ambulance_historical_batch_pipeline
```

The DAG can be triggered through the configured Airflow environment after the relevant source data and dependencies are available.

### Step 6: Connect Power BI

Configure the Power BI PostgreSQL connection using the local PostgreSQL serving configuration:

```text
Host: localhost
Port: 5433
Database: ambulance
```

Use the credentials configured in your local environment. Never publish passwords or secrets in the repository.

---

## 11. Engineering and Data Integrity Considerations

The platform incorporates several engineering practices:

- Explicit event schemas and validation.
- Ambulance and incident lifecycle management.
- Configurable synthetic-data generation.
- Durable Spark streaming checkpoints.
- Historical data validation.
- Structured event processing.
- Separate operational and analytical serving layers.
- SHA-256 record hashes for historical idempotency.
- Orchestrated batch workflows.
- Reproducible Docker-based services.

Historical event identity is not assumed to be globally unique through `event_id` alone. Data-quality and deduplication procedures must consider the observation grain and relevant event attributes.

---

## 12. Project Scope and Limitations

This project demonstrates an end-to-end data engineering and business intelligence architecture using synthetic emergency-response data.

It does not currently provide:

- Live Rescue 1122 integration.
- Actual ambulance GPS-device connectivity.
- Real hospital-system integration.
- Autonomous ambulance dispatch.
- Road-network route optimisation.
- Validated AI-based emergency-demand forecasting.
- Validated mortality or patient-outcome improvements.

The platform is an engineering simulation and analytics prototype intended for demonstration, learning, further research, and potential future development.

Any real-world institutional application would require appropriate permissions, data-sharing agreements, security controls, technical validation, and operational evaluation.

---

## 13. Future Research and Development

Potential future research directions include:

- AI-assisted emergency-demand forecasting.
- Ambulance allocation and repositioning optimisation.
- Geographic service-coverage and fairness evaluation.
- Uncertainty-aware decision support.
- Hospital-readiness analytics.
- Approved integration with institutional operational data.
- Comparative simulation and performance evaluation.

These are potential research extensions, not capabilities claimed as completed in the current prototype.

---

## 14. Project Information

**Project Name:** Real-Time Emergency Response & Ambulance Intelligence Platform

**Project Category:** Big Data Engineering / Real-Time Data Processing / Business Intelligence

**Development Environment:** Docker-based data engineering infrastructure

**Data Type:** Synthetic / Simulated Data

**Primary Technologies:** Python, Kafka, Spark, Hadoop, Hive, PySpark, Airflow, PostgreSQL, and Power BI.

---

## 15. Author

**Anees Ahmad**

Data Engineering | Big Data | Python | SQL | Apache Spark | Apache Kafka | Power BI

Developed as an end-to-end Big Data Engineering portfolio project.

---

## License

A repository license has not yet been specified. Reuse and redistribution rights should follow the license file included with the repository, if one is added.
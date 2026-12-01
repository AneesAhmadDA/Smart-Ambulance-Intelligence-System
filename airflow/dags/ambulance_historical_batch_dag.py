from datetime import timedelta

import pendulum

from airflow.sdk import DAG
from airflow.providers.docker.operators.docker import DockerOperator
from docker.types import Mount


# ============================================================
# PROJECT CONFIGURATION
# ============================================================

PROJECT_NETWORK = "real_time_ambulance_platform_default"

SPARK_BATCH_IMAGE = "ambulance-spark-batch:phase8"

HIVE_IMAGE = "apache/hive:4.1.0"

POSTGRES_IMAGE = "postgres:17-bookworm"

HDFS_BASE = "hdfs://namenode:8020"


# ============================================================
# POSTGRESQL CONFIGURATION
# ============================================================

POSTGRES_HOST = "ambulance-postgres"
POSTGRES_PORT = "5432"
POSTGRES_DB = "ambulance"
POSTGRES_USER = "ambulance"
POSTGRES_PASSWORD = "ambulance_password"


# ============================================================
# HOST PATH
# ============================================================
#
# This folder contains:
#
# batch/
#   postgres_loader/
#       phase7_to_postgres.py
#       merge_phase7.sql
#
# DockerOperator will bind-mount this Windows host directory
# into the task containers.
#
# ============================================================

POSTGRES_LOADER_HOST_PATH = (
    r"C:\Users\pc\OneDrive\Documents\general_doc"
    r"\Ambulance_based_projct\real_time_ambulance_platform"
    r"\batch\postgres_loader"
)


# ============================================================
# DOCKER BIND MOUNT
# ============================================================

POSTGRES_LOADER_MOUNT = Mount(
    source=POSTGRES_LOADER_HOST_PATH,
    target="/opt/postgres-loader",
    type="bind",
    read_only=True,
)


# ============================================================
# DAG
# ============================================================

with DAG(
    dag_id="ambulance_historical_batch_pipeline",

    description=(
        "Orchestrates the Phase 7 historical PySpark batch pipeline "
        "from HDFS source validation through curated HDFS, Hive, "
        "and PostgreSQL Gold validation."
    ),

    start_date=pendulum.datetime(
        2026,
        9,
        28,
        tz="UTC",
    ),

    schedule="@daily",

    catchup=False,

    max_active_runs=1,

    default_args={
        "owner": "anees",
        "retries": 2,
        "retry_delay": timedelta(minutes=2),
    },

    tags=[
        "ambulance",
        "phase8",
        "phase9",
        "pyspark",
        "hdfs",
        "hive",
        "postgresql",
        "historical-batch",
    ],
) as dag:

    # ========================================================
    # 1. VALIDATE PHASE 6 SOURCE DATA
    # ========================================================

    validate_source_data = DockerOperator(
        task_id="validate_source_data",

        image=SPARK_BATCH_IMAGE,

        docker_url="unix://var/run/docker.sock",

        network_mode=PROJECT_NETWORK,

        mount_tmp_dir=False,

        auto_remove="success",

        command=[
            "bash",
            "-c",
            """
set -e

cat > /tmp/validate_source_data.py <<'PYTHON'

from pyspark.sql import SparkSession


spark = (
    SparkSession.builder
    .master("local[2]")
    .config(
        "spark.hadoop.fs.defaultFS",
        "hdfs://namenode:8020"
    )
    .getOrCreate()
)


paths = {
    "ambulance_telemetry":
        "hdfs://namenode:8020/data/ambulance_telemetry",

    "emergency_events":
        "hdfs://namenode:8020/data/emergency_events",

    "dispatch_events":
        "hdfs://namenode:8020/data/dispatch_events",

    "hospital_capacity":
        "hdfs://namenode:8020/data/hospital_capacity",
}


for name, path in paths.items():

    count = spark.read.parquet(path).count()

    print(f"{name}: {count} records")

    if count == 0:
        raise Exception(
            f"{name} source is empty: {path}"
        )


print("SOURCE VALIDATION PASSED")

spark.stop()

PYTHON

/opt/spark/bin/spark-submit \
    --master local[2] \
    --conf spark.hadoop.fs.defaultFS=hdfs://namenode:8020 \
    /tmp/validate_source_data.py
""",
        ],
    )


    # ========================================================
    # 2. RUN PHASE 7 PYSPARK BATCH
    # ========================================================

    run_pyspark_batch = DockerOperator(
        task_id="run_pyspark_batch",

        image=SPARK_BATCH_IMAGE,

        docker_url="unix://var/run/docker.sock",

        network_mode=PROJECT_NETWORK,

        mount_tmp_dir=False,

        auto_remove="success",

        working_dir="/opt/ambulance-batch",

        command=[
            "/opt/spark/bin/spark-submit",
            "--master",
            "local[4]",
            "--conf",
            "spark.hadoop.fs.defaultFS=hdfs://namenode:8020",
            "/opt/ambulance-batch/curated_analytical_layer.py",
        ],
    )


    # ========================================================
    # 3. VALIDATE CURATED HDFS OUTPUTS
    # ========================================================

    validate_curated_outputs = DockerOperator(
        task_id="validate_curated_outputs",

        image=SPARK_BATCH_IMAGE,

        docker_url="unix://var/run/docker.sock",

        network_mode=PROJECT_NETWORK,

        mount_tmp_dir=False,

        auto_remove="success",

        command=[
            "bash",
            "-c",
            """
set -e

cat > /tmp/validate_curated_outputs.py <<'PYTHON'

from pyspark.sql import SparkSession


spark = (
    SparkSession.builder
    .master("local[2]")
    .config(
        "spark.hadoop.fs.defaultFS",
        "hdfs://namenode:8020"
    )
    .getOrCreate()
)


paths = {

    "emergency_analytics":
        "hdfs://namenode:8020/data/curated/emergency_analytics",

    "ambulance_analytics":
        "hdfs://namenode:8020/data/curated/ambulance_analytics",

    "hospital_analytics":
        "hdfs://namenode:8020/data/curated/hospital_analytics",

    "zone_analytics":
        "hdfs://namenode:8020/data/curated/zone_analytics",

    "kpi_summary":
        "hdfs://namenode:8020/data/curated/kpi_summary",
}


for name, path in paths.items():

    count = spark.read.parquet(path).count()

    print(f"{name}: {count} records")

    if count == 0:
        raise Exception(
            f"{name} curated output is empty: {path}"
        )


print("CURATED OUTPUT VALIDATION PASSED")

spark.stop()

PYTHON

/opt/spark/bin/spark-submit \
    --master local[2] \
    --conf spark.hadoop.fs.defaultFS=hdfs://namenode:8020 \
    /tmp/validate_curated_outputs.py
""",
        ],
    )


    # ========================================================
    # 4. VALIDATE HIVE CURATED TABLES
    # ========================================================

    validate_hive_outputs = DockerOperator(
        task_id="validate_hive_outputs",

        image=HIVE_IMAGE,

        docker_url="unix://var/run/docker.sock",

        network_mode=PROJECT_NETWORK,

        mount_tmp_dir=False,

        auto_remove="success",

        command=[
            "bash",
            "-c",
            """
set -e

beeline \
  -u 'jdbc:hive2://hive-server:10000/default' \
  --hiveconf hive.execution.engine=mr \
  --silent=true \
  --showHeader=true \
  --outputformat=tsv2 \
  -e "
    SELECT 'emergency_analytics', COUNT(*)
    FROM emergency_analytics;

    SELECT 'ambulance_analytics', COUNT(*)
    FROM ambulance_analytics;

    SELECT 'hospital_analytics', COUNT(*)
    FROM hospital_analytics;

    SELECT 'zone_analytics', COUNT(*)
    FROM zone_analytics;

    SELECT 'kpi_summary', COUNT(*)
    FROM kpi_summary;
  "
""",
        ],
    )


    # ========================================================
    # 5. LOAD PHASE 7 DATA INTO POSTGRESQL STAGING
    # ========================================================
    #
    # Existing file:
    #
    # batch/postgres_loader/phase7_to_postgres.py
    #
    # This task loads:
    #
    # staging.phase7_emergency
    # staging.phase7_ambulance
    # staging.phase7_hospital
    # staging.phase7_zone
    # staging.phase7_kpi
    #
    # ========================================================

    load_postgresql_staging = DockerOperator(
        task_id="load_postgresql_staging",

        image=SPARK_BATCH_IMAGE,

        docker_url="unix://var/run/docker.sock",

        network_mode=PROJECT_NETWORK,

        mount_tmp_dir=False,

        auto_remove="success",

        mounts=[
            POSTGRES_LOADER_MOUNT,
        ],

        command=[
            "bash",
            "-c",
            """
set -e

echo "============================================================"
echo "PHASE 9 - POSTGRESQL STAGING LOAD"
echo "============================================================"

echo "Checking Phase 7 PostgreSQL loader..."

test -f /opt/postgres-loader/phase7_to_postgres.py

echo "Loader found:"
ls -lh /opt/postgres-loader/phase7_to_postgres.py

echo ""
echo "Checking PostgreSQL JDBC driver..."

ls -lh /opt/spark/jars/postgresql-42.7.8.jar

echo ""
echo "Running Phase 7 → PostgreSQL staging loader..."

 /opt/spark/bin/spark-submit \
    --master local[4] \
    --conf spark.hadoop.fs.defaultFS=hdfs://namenode:8020 \
    --jars /opt/spark/jars/postgresql-42.7.8.jar \
    /opt/postgres-loader/phase7_to_postgres.py

echo ""
echo "============================================================"
echo "POSTGRESQL STAGING LOAD PASSED"
echo "============================================================"
""",
        ],
    )


    # ========================================================
    # 6. MERGE POSTGRESQL STAGING INTO GOLD
    # ========================================================
    #
    # Existing file:
    #
    # batch/postgres_loader/merge_phase7.sql
    #
    # Staging:
    #
    # staging.phase7_emergency
    # staging.phase7_ambulance
    # staging.phase7_hospital
    # staging.phase7_zone
    # staging.phase7_kpi
    #
    # Gold:
    #
    # warehouse.emergency_analytics
    # warehouse.ambulance_analytics_snapshot
    # warehouse.hospital_analytics_snapshot
    # warehouse.zone_analytics_snapshot
    # warehouse.kpi_summary
    #
    # Idempotency:
    #
    # ON CONFLICT (record_hash) DO NOTHING
    #
    # ========================================================

    merge_postgresql_gold = DockerOperator(
        task_id="merge_postgresql_gold",

        image=POSTGRES_IMAGE,

        docker_url="unix://var/run/docker.sock",

        network_mode=PROJECT_NETWORK,

        mount_tmp_dir=False,

        auto_remove="success",

        mounts=[
            POSTGRES_LOADER_MOUNT,
        ],

        environment={
            "PGHOST": POSTGRES_HOST,
            "PGPORT": POSTGRES_PORT,
            "PGDATABASE": POSTGRES_DB,
            "PGUSER": POSTGRES_USER,
            "PGPASSWORD": POSTGRES_PASSWORD,
        },

        command=[
            "bash",
            "-c",
            """
set -e

echo "============================================================"
echo "PHASE 9 - POSTGRESQL GOLD MERGE"
echo "============================================================"

test -f /opt/postgres-loader/merge_phase7.sql

echo "Merge SQL found:"
ls -lh /opt/postgres-loader/merge_phase7.sql

echo ""
echo "Executing PostgreSQL Gold merge..."

psql \
    -h "$PGHOST" \
    -p "$PGPORT" \
    -U "$PGUSER" \
    -d "$PGDATABASE" \
    -v ON_ERROR_STOP=1 \
    -f /opt/postgres-loader/merge_phase7.sql

echo ""
echo "============================================================"
echo "POSTGRESQL GOLD MERGE PASSED"
echo "============================================================"
""",
        ],
    )


    # ========================================================
    # 7. VALIDATE POSTGRESQL GOLD
    # ========================================================

    validate_postgresql_gold = DockerOperator(
        task_id="validate_postgresql_gold",

        image=POSTGRES_IMAGE,

        docker_url="unix://var/run/docker.sock",

        network_mode=PROJECT_NETWORK,

        mount_tmp_dir=False,

        auto_remove="success",

        environment={
            "PGHOST": POSTGRES_HOST,
            "PGPORT": POSTGRES_PORT,
            "PGDATABASE": POSTGRES_DB,
            "PGUSER": POSTGRES_USER,
            "PGPASSWORD": POSTGRES_PASSWORD,
        },

        command=[
            "bash",
            "-c",
            """
set -e

echo "============================================================"
echo "PHASE 9 - POSTGRESQL GOLD VALIDATION"
echo "============================================================"

echo ""
echo "Gold table counts:"
echo ""

psql \
    -h "$PGHOST" \
    -p "$PGPORT" \
    -U "$PGUSER" \
    -d "$PGDATABASE" \
    -v ON_ERROR_STOP=1 \
    -c "
SELECT
    'emergency_analytics' AS dataset,
    COUNT(*) AS records
FROM warehouse.emergency_analytics

UNION ALL

SELECT
    'ambulance_analytics_snapshot',
    COUNT(*)
FROM warehouse.ambulance_analytics_snapshot

UNION ALL

SELECT
    'hospital_analytics_snapshot',
    COUNT(*)
FROM warehouse.hospital_analytics_snapshot

UNION ALL

SELECT
    'zone_analytics_snapshot',
    COUNT(*)
FROM warehouse.zone_analytics_snapshot

UNION ALL

SELECT
    'kpi_summary',
    COUNT(*)
FROM warehouse.kpi_summary

ORDER BY dataset;
"


echo ""
echo "Checking staged records are fully reconciled..."
echo ""


# ------------------------------------------------------------
# Emergency reconciliation
# ------------------------------------------------------------

missing_emergency=$(
    psql \
        -h "$PGHOST" \
        -p "$PGPORT" \
        -U "$PGUSER" \
        -d "$PGDATABASE" \
        -tAc "
            SELECT COUNT(*)
            FROM staging.phase7_emergency s
            LEFT JOIN warehouse.emergency_analytics w
                ON w.record_hash = s.record_hash
            WHERE w.record_hash IS NULL;
        "
)

echo "Emergency missing from Gold: $missing_emergency"

if [ "$missing_emergency" -ne 0 ]; then
    echo "ERROR: Emergency staging records not fully reconciled."
    exit 1
fi


# ------------------------------------------------------------
# Ambulance reconciliation
# ------------------------------------------------------------

missing_ambulance=$(
    psql \
        -h "$PGHOST" \
        -p "$PGPORT" \
        -U "$PGUSER" \
        -d "$PGDATABASE" \
        -tAc "
            SELECT COUNT(*)
            FROM staging.phase7_ambulance s
            LEFT JOIN warehouse.ambulance_analytics_snapshot w
                ON w.record_hash = s.record_hash
            WHERE w.record_hash IS NULL;
        "
)

echo "Ambulance missing from Gold: $missing_ambulance"

if [ "$missing_ambulance" -ne 0 ]; then
    echo "ERROR: Ambulance staging records not fully reconciled."
    exit 1
fi


# ------------------------------------------------------------
# Hospital reconciliation
# ------------------------------------------------------------

missing_hospital=$(
    psql \
        -h "$PGHOST" \
        -p "$PGPORT" \
        -U "$PGUSER" \
        -d "$PGDATABASE" \
        -tAc "
            SELECT COUNT(*)
            FROM staging.phase7_hospital s
            LEFT JOIN warehouse.hospital_analytics_snapshot w
                ON w.record_hash = s.record_hash
            WHERE w.record_hash IS NULL;
        "
)

echo "Hospital missing from Gold: $missing_hospital"

if [ "$missing_hospital" -ne 0 ]; then
    echo "ERROR: Hospital staging records not fully reconciled."
    exit 1
fi


# ------------------------------------------------------------
# Zone reconciliation
# ------------------------------------------------------------

missing_zone=$(
    psql \
        -h "$PGHOST" \
        -p "$PGPORT" \
        -U "$PGUSER" \
        -d "$PGDATABASE" \
        -tAc "
            SELECT COUNT(*)
            FROM staging.phase7_zone s
            LEFT JOIN warehouse.zone_analytics_snapshot w
                ON w.record_hash = s.record_hash
            WHERE w.record_hash IS NULL;
        "
)

echo "Zone missing from Gold: $missing_zone"

if [ "$missing_zone" -ne 0 ]; then
    echo "ERROR: Zone staging records not fully reconciled."
    exit 1
fi


# ------------------------------------------------------------
# KPI reconciliation
# ------------------------------------------------------------

missing_kpi=$(
    psql \
        -h "$PGHOST" \
        -p "$PGPORT" \
        -U "$PGUSER" \
        -d "$PGDATABASE" \
        -tAc "
            SELECT COUNT(*)
            FROM staging.phase7_kpi s
            LEFT JOIN warehouse.kpi_summary w
                ON w.record_hash = s.record_hash
            WHERE w.record_hash IS NULL;
        "
)

echo "KPI missing from Gold: $missing_kpi"

if [ "$missing_kpi" -ne 0 ]; then
    echo "ERROR: KPI staging records not fully reconciled."
    exit 1
fi


echo ""
echo "============================================================"
echo "POSTGRESQL GOLD RECONCILIATION PASSED"
echo "============================================================"


# ------------------------------------------------------------
# Validate Gold record counts
# ------------------------------------------------------------

echo ""
echo "Validating minimum Phase 7 Gold counts..."
echo ""


emergency_count=$(
    psql \
        -h "$PGHOST" \
        -p "$PGPORT" \
        -U "$PGUSER" \
        -d "$PGDATABASE" \
        -tAc "
            SELECT COUNT(*)
            FROM warehouse.emergency_analytics;
        "
)

ambulance_count=$(
    psql \
        -h "$PGHOST" \
        -p "$PGPORT" \
        -U "$PGUSER" \
        -d "$PGDATABASE" \
        -tAc "
            SELECT COUNT(*)
            FROM warehouse.ambulance_analytics_snapshot;
        "
)

hospital_count=$(
    psql \
        -h "$PGHOST" \
        -p "$PGPORT" \
        -U "$PGUSER" \
        -d "$PGDATABASE" \
        -tAc "
            SELECT COUNT(*)
            FROM warehouse.hospital_analytics_snapshot;
        "
)

zone_count=$(
    psql \
        -h "$PGHOST" \
        -p "$PGPORT" \
        -U "$PGUSER" \
        -d "$PGDATABASE" \
        -tAc "
            SELECT COUNT(*)
            FROM warehouse.zone_analytics_snapshot;
        "
)

kpi_count=$(
    psql \
        -h "$PGHOST" \
        -p "$PGPORT" \
        -U "$PGUSER" \
        -d "$PGDATABASE" \
        -tAc "
            SELECT COUNT(*)
            FROM warehouse.kpi_summary;
        "
)


echo "Emergency Gold : $emergency_count"
echo "Ambulance Gold : $ambulance_count"
echo "Hospital Gold  : $hospital_count"
echo "Zone Gold      : $zone_count"
echo "KPI Gold       : $kpi_count"


if [ "$emergency_count" -lt 80 ]; then
    echo "ERROR: Emergency Gold count is below expected Phase 7 baseline."
    exit 1
fi

if [ "$ambulance_count" -lt 100 ]; then
    echo "ERROR: Ambulance Gold count is below expected Phase 7 baseline."
    exit 1
fi

if [ "$hospital_count" -lt 20 ]; then
    echo "ERROR: Hospital Gold count is below expected Phase 7 baseline."
    exit 1
fi

if [ "$zone_count" -lt 4 ]; then
    echo "ERROR: Zone Gold count is below expected Phase 7 baseline."
    exit 1
fi

if [ "$kpi_count" -lt 1 ]; then
    echo "ERROR: KPI Gold count is below expected Phase 7 baseline."
    exit 1
fi


echo ""
echo "============================================================"
echo "PHASE 9.10 POSTGRESQL GOLD VALIDATION PASSED"
echo "============================================================"
""",
        ],
    )


    # ========================================================
    # COMPLETE DEPENDENCY CHAIN
    # ========================================================
    #
    # PHASE 8:
    #
    # validate_source_data
    #          ↓
    # run_pyspark_batch
    #          ↓
    # validate_curated_outputs
    #          ↓
    # validate_hive_outputs
    #
    # PHASE 9.10:
    #
    # validate_hive_outputs
    #          ↓
    # load_postgresql_staging
    #          ↓
    # merge_postgresql_gold
    #          ↓
    # validate_postgresql_gold
    #
    # ========================================================

    (
        validate_source_data
        >> run_pyspark_batch
        >> validate_curated_outputs
        >> validate_hive_outputs
        >> load_postgresql_staging
        >> merge_postgresql_gold
        >> validate_postgresql_gold
    )
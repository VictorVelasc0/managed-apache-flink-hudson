import os
import logging
from pathlib import Path
from pyflink.table import EnvironmentSettings, TableEnvironment
from utils.config import get_application_properties, property_map, get_secret

# --------- LOGGING CONFIGURATION ---------
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
LOGGER = logging.getLogger(__name__)


# ---------VARIABLES-----------
IS_LOCAL = os.environ.get("ENV", "").lower() == "dev"
application_name = "cdc_mysql_postgres_iceberg"
base_path = Path(__file__).parent
APPLICATION_PROPERTIES_FILE_PATH = f"{base_path}/application_properties.json" if IS_LOCAL else "/etc/flink/application_properties.json"


#################################################################################
# 1. Creates the execution environment
#################################################################################
env_settings = EnvironmentSettings.in_streaming_mode()
table_env = TableEnvironment.create(env_settings)
table_env.get_config().set("pipeline.name", application_name)

if IS_LOCAL:
    table_env.get_config().set("execution.checkpointing.interval", "60s")
    table_env.get_config().set("execution.checkpointing.mode", "EXACTLY_ONCE")
    table_env.get_config().set("state.backend", "rocksdb")
    LOGGER.info("Running in local mode. Applying local checkpoint/state settings.")
else:
    LOGGER.info("Running in AWS mode. Using managed Flink runtime settings.")



def main() -> None:
    LOGGER.info("Starting job bootstrap")

    #################################################################################
    # 2. Loads application properties
    #################################################################################
    app_properties = get_application_properties(properties_dir=APPLICATION_PROPERTIES_FILE_PATH)
    app_config = property_map(props=app_properties, property_group_id="ApplicationConfig")
    LOGGER.info("Loaded ApplicationConfig from: %s", APPLICATION_PROPERTIES_FILE_PATH)
    LOGGER.info(f"Application configuration: {app_config}")


    #################################################################################
    # 3. Creates source tables
    #################################################################################
    # MYSQL CDC Source Tables
    LOGGER.info("Creating source tables")
    table_env.execute_sql(f"""
        CREATE TEMPORARY TABLE IF NOT EXISTS default_catalog.default_database.person (
            person_id  INT,
            first_name STRING,
            last_name  STRING,
            email      STRING,
            phone      STRING,
            dob        DATE,
            curp       STRING,
            created_at TIMESTAMP(3),
            isActive   TINYINT,
            PRIMARY KEY (person_id) NOT ENFORCED
        ) WITH (
            'connector'         = 'mysql-cdc',
            'hostname'          = '{get_secret("MYSQL_HOSTNAME", env=app_config["env"])}',
            'port'              = '{get_secret("MYSQL_PORT", env=app_config["env"])}',
            'username'          = '{get_secret("MYSQL_USERNAME", env=app_config["env"])}',
            'password'          = '{get_secret("MYSQL_PASSWORD", env=app_config["env"])}',
            'database-name'     = '{get_secret("MYSQL_DATABASE", env=app_config["env"])}',
            'table-name'        = 'person',
            'server-time-zone'  = 'UTC',
            'scan.startup.mode' = '{app_config['scan_startup_mode']}'
        )
    """)

    table_env.execute_sql(f"""
        CREATE TEMPORARY TABLE IF NOT EXISTS default_catalog.default_database.requests (
            request_id  INT,
            person_id  INT,
            vehicle_code  STRING,
            created_at TIMESTAMP(3),
            isActive   TINYINT,
            PRIMARY KEY (request_id) NOT ENFORCED
        ) WITH (
            'connector'         = 'mysql-cdc',
            'hostname'          = '{get_secret("MYSQL_HOSTNAME", env=app_config["env"])}',
            'port'              = '{get_secret("MYSQL_PORT", env=app_config["env"])}',
            'username'          = '{get_secret("MYSQL_USERNAME", env=app_config["env"])}',
            'password'          = '{get_secret("MYSQL_PASSWORD", env=app_config["env"])}',
            'database-name'     = '{get_secret("MYSQL_DATABASE", env=app_config["env"])}',
            'table-name'        = 'requests',
            'server-time-zone'  = 'UTC',
            'scan.startup.mode' = '{app_config['scan_startup_mode']}'
        )
    """)


    # -- Postgres CDC Source Tables
    table_env.execute_sql(f"""
        CREATE TEMPORARY TABLE IF NOT EXISTS default_catalog.default_database.vehicle_inventory (
            vehicle_id  INT,
            vin         STRING,
            `model`     STRING,
            trim_level  STRING,
            color       STRING,
            vehicle_code  STRING,
            production_date DATE,
            inventory_status STRING,
            msrp        DECIMAL(12, 2),
            updated_at TIMESTAMP(3),
            is_active   BOOLEAN,
            PRIMARY KEY (vehicle_id) NOT ENFORCED
        ) WITH (
            'connector'         = 'postgres-cdc',
            'hostname'          = '{get_secret("POSTGRES_HOSTNAME", env=app_config["env"])}',
            'port'              = '{get_secret("POSTGRES_PORT", env=app_config["env"])}',
            'username'          = '{get_secret("POSTGRES_USERNAME", env=app_config["env"])}',
            'password'          = '{get_secret("POSTGRES_PASSWORD", env=app_config["env"])}',
            'database-name'     = '{get_secret("POSTGRES_DATABASE", env=app_config["env"])}',
            'schema-name'       = '{get_secret("POSTGRES_SCHEMA", env=app_config["env"])}',
            'table-name'        = 'vehicle_inventory',
            'scan.startup.mode' = '{app_config['scan_startup_mode']}',
            'slot.name'         = '{app_config["postgres_slot_name"]}_{app_config["env"]}',
            'decoding.plugin.name' = 'pgoutput', 
            'debezium.publication.autocreate.mode' = 'disabled',
            'debezium.publication.name' = '{app_config["postgres_slot_name"]}_pub',
            'scan.incremental.snapshot.enabled' = 'true'
        )
    """)


    #################################################################################
    # 4. Creates sink table in Iceberg
    #################################################################################
    LOGGER.info(f"Creating catalog {app_config['glue_catalog']} if not exists")
    table_env.execute_sql(f"""
        CREATE CATALOG IF NOT EXISTS {app_config['glue_catalog']} WITH (
            'type'         = 'iceberg',
            'catalog-impl' = 'org.apache.iceberg.aws.glue.GlueCatalog',
            'warehouse'    = '{app_config['s3_lakehouse']}/',
            'glue.region'  = '{app_config['aws_region']}',
            'io-impl'      = 'org.apache.iceberg.aws.s3.S3FileIO' 
        );
    """)

    LOGGER.info(f"Using catalog {app_config['glue_catalog']}")
    table_env.execute_sql(f"""
        USE CATALOG {app_config['glue_catalog']}
    """
    )

    LOGGER.info(f"Creating database if not exists {app_config['glue_database']}")
    table_env.execute_sql(f"""
        CREATE DATABASE IF NOT EXISTS {app_config['glue_database']}
    """)

    LOGGER.info(f"Using database {app_config['glue_database']}")
    table_env.execute_sql(f"""
        USE {app_config['glue_database']}
    """
)

    LOGGER.info(f"Creating sink table {app_config['glue_database']}.request_vehicle_availability")
    table_env.execute_sql(f"""
        CREATE TABLE IF NOT EXISTS {app_config['glue_database']}.request_vehicle_availability (
            vehicle_code               STRING,
            model_name                 STRING,
            active_requests            BIGINT,
            requests_with_availability BIGINT,
            coverage_pct               DECIMAL(5, 2),
            metric_updated_at          TIMESTAMP(3),
            PRIMARY KEY (vehicle_code) NOT ENFORCED
        ) WITH (
            'format-version'        = '2',
            'write.upsert.enabled'  = 'true',
            'write.format.default'  = 'parquet',
            'location'              = '{app_config['s3_lakehouse']}/{app_config['glue_database']}/request_vehicle_availability'
        )
    """)


    #################################################################################
    # 5. Streaming insert from CDC source to Iceberg sink
    #################################################################################
    LOGGER.info(
        f"Streaming insert process from CDC source to Iceberg sink "
        f"{app_config['glue_database']}.request_vehicle_availability"
    )
    table_result = table_env.execute_sql(f"""
        INSERT INTO {app_config['glue_database']}.request_vehicle_availability
        WITH inventory_lookup AS (
        SELECT
            vi.vehicle_code,
            MAX(
                CASE
                    WHEN vi.trim_level IS NULL OR TRIM(vi.trim_level) = '' THEN vi.`model`
                    ELSE CONCAT(vi.`model`, ' ', vi.trim_level)
                END
            ) AS model_name
        FROM default_catalog.default_database.vehicle_inventory vi
        GROUP BY vi.vehicle_code
        ),
        per_request AS (
        SELECT
            r.vehicle_code,
            r.request_id,
            MAX(CASE WHEN vi.inventory_status = 'AVAILABLE' THEN 1 ELSE 0 END) AS has_available_vehicle
        FROM default_catalog.default_database.requests r
        LEFT JOIN default_catalog.default_database.person p
            ON r.person_id = p.person_id
        LEFT JOIN default_catalog.default_database.vehicle_inventory vi
            ON r.vehicle_code = vi.vehicle_code
        WHERE r.isActive = 1
          AND p.isActive = 1
          AND r.vehicle_code IS NOT NULL
        GROUP BY
            r.request_id,
            r.vehicle_code
        )
        SELECT
            pr.vehicle_code,
            COALESCE(il.model_name, 'UNKNOWN_MODEL') AS model_name,
            COUNT(*) AS active_requests,
            SUM(CAST(pr.has_available_vehicle AS BIGINT)) AS requests_with_availability,
            CAST(ROUND(100.0 * SUM(CAST(pr.has_available_vehicle AS DOUBLE)) / COUNT(*), 2) AS DECIMAL(5, 2)) AS coverage_pct,
            CURRENT_TIMESTAMP AS metric_updated_at
        FROM per_request pr
        LEFT JOIN inventory_lookup il
            ON pr.vehicle_code = il.vehicle_code
        GROUP BY
            pr.vehicle_code,
            COALESCE(il.model_name, 'UNKNOWN_MODEL')
    """)

    if IS_LOCAL: # Wait for the job to finish in local mode
        table_result.wait()
    LOGGER.info("✓ Job Send — ID: %s", table_result.get_job_client().get_job_id())

if __name__ == "__main__":
    main()

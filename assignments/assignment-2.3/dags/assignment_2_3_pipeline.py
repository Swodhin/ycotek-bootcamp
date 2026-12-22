
import json
from datetime import datetime, timedelta
from pathlib import Path

from airflow.sdk import dag, task, get_current_context
from airflow.providers.standard.sensors.filesystem import FileSensor
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook


# ============================================================
# 1. CONFIGURATION
# ============================================================

ASSIGNMENT_DIRECTORY = (
    Path(__file__).resolve().parents[2] / "assignment-2.3"
)

CONFIG_FILE = (
    ASSIGNMENT_DIRECTORY
    / "include"
    / "config"
    / "assignment_2_3.json"
)


def read_config():
    with CONFIG_FILE.open("r", encoding="utf-8") as file:
        return json.load(file)


def get_run_settings():
    context = get_current_context()
    dag_run = context.get("dag_run")
    run_conf = (dag_run.conf or {}) if dag_run else {}

    load_mode = run_conf.get("load_mode", "daily").lower()

    if load_mode not in {"daily", "historical"}:
        raise ValueError(
            "Invalid load_mode. Use 'daily' or 'historical'."
        )

    if load_mode == "historical":
        return {
            "load_mode": "historical",
            "run_date": None,
        }

    run_date = run_conf.get("run_date")

    if not run_date:
        run_date = context["data_interval_start"].strftime("%Y%m%d")

    try:
        parsed_date = datetime.strptime(run_date, "%Y%m%d")
    except (TypeError, ValueError):
        raise ValueError(
            "Invalid run_date. Use YYYYMMDD format."
        )

    if parsed_date.strftime("%Y%m%d") != run_date:
        raise ValueError("run_date must use YYYYMMDD format.")

    allowed_dates = {
        "20261001",
        "20261002",
        "20261003",
        "20261004",
        "20261005",
    }

    if run_date not in allowed_dates:
        raise ValueError(
            f"Date {run_date} is outside the daily assignment period."
        )

    return {
        "load_mode": "daily",
        "run_date": run_date,
    }


# ============================================================
# 2. DEFINE DAG
# ============================================================

@dag(
    dag_id="assignment_2_3_pipeline",
    start_date=datetime(2026, 10, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=2),
    },
    tags=["assignment_2_3", "pipeline", "historical"],
)
def assignment_2_3_pipeline():

    config = read_config()

    # ========================================================
    # 3. RUN DATABASE SETUP BEFORE INGESTION
    # ========================================================

    @task
    def setup_database():

        task_config = read_config()
        sql_directory = Path(task_config["sql_directory"])

        setup_files = [
            "01_Bronze_Setup.sql",
            "02_Silver_Setup.sql",
            "04_Gold_Setup.sql",
        ]

        hook = SnowflakeHook(
            snowflake_conn_id=task_config["snowflake_connection_id"]
        )

        connection = hook.get_conn()
        cursor = connection.cursor()

        try:
            connection.autocommit(True)

            for file_name in setup_files:

                sql_file = sql_directory / file_name

                if not sql_file.is_file():
                    raise FileNotFoundError(
                        f"SQL file not found: {sql_file}"
                    )

                sql = sql_file.read_text(encoding="utf-8")
                statements = hook.split_sql_string(sql)

                print(f"Executing setup: {file_name}")

                for statement in statements:
                    if statement.strip():
                        cursor.execute(statement)

                print(f"Completed setup: {file_name}")

        finally:
            cursor.close()
            connection.close()

    database_setup = setup_database()

    # ========================================================
    # 4. SELECT SOURCE FILES
    # ========================================================

    @task
    def get_file_specs():

        settings = get_run_settings()
        all_files = read_config()["files"]

        if settings["load_mode"] == "historical":

            selected_files = [
                spec
                for spec in all_files
                if spec.get("historical", False)
            ]

            if len(selected_files) != 9:
                raise ValueError(
                    "Expected 9 historical files. "
                    "Check the JSON configuration."
                )

        else:

            run_date = settings["run_date"]

            selected_files = [
                spec
                for spec in all_files
                if (
                    spec["file"] == "store_region_mapping.csv"
                    or spec["file"].endswith(f"{run_date}.csv")
                    or (
                        run_date == "20261001"
                        and spec["file"] == "store_master_20260924.csv"
                    )
                )
            ]

            required_folders = {
                "item_master",
                "pos_sales",
                "inventory_snapshot",
            }

            selected_folders = {
                spec["folder"]
                for spec in selected_files
            }

            missing_folders = required_folders - selected_folders

            if missing_folders:
                raise ValueError(
                    f"Missing daily source files: {sorted(missing_folders)}"
                )

        if not selected_files:
            raise ValueError("No source files selected.")

        print(f"Load mode: {settings['load_mode']}")
        print(f"Run date: {settings['run_date']}")
        print(f"Selected {len(selected_files)} files:")

        for spec in selected_files:
            print(f"- {spec['folder']}/{spec['file']}")

        return selected_files

    @task
    def get_sensor_paths(file_specs):
        return [
            f'{spec["folder"]}/{spec["file"]}'
            for spec in file_specs
        ]

    file_specs = get_file_specs()
    sensor_paths = get_sensor_paths(file_specs)

    # ========================================================
    # 5. WAIT FOR SOURCE FILES
    # ========================================================

    wait_for_files = FileSensor.partial(
        task_id="wait_for_source_files",
        fs_conn_id=config["filesystem_connection_id"],
        poke_interval=config["sensors"]["poke_interval"],
        timeout=config["sensors"]["timeout"],
        mode="reschedule",
    ).expand(filepath=sensor_paths)

    # ========================================================
    # 6. BRONZE INGESTION
    # ========================================================

    @task
    def ingest_file(file_spec):

        task_config = read_config()
        data_directory = Path(task_config["data_directory"])

        local_file = (
            data_directory
            / file_spec["folder"]
            / file_spec["file"]
        )

        if not local_file.is_file():
            raise FileNotFoundError(
                f"Source file not found: {local_file}"
            )

        hook = SnowflakeHook(
            snowflake_conn_id=task_config["snowflake_connection_id"]
        )

        connection = hook.get_conn()
        cursor = connection.cursor()

        try:
            stage = task_config["stage"]
            stage_folder = file_spec["stage_folder"]
            file_name = file_spec["file"]

            put_sql = f"""
                PUT file://{local_file}
                @{stage}/{stage_folder}/
                AUTO_COMPRESS=FALSE
                OVERWRITE=TRUE
            """

            cursor.execute(put_sql)

            columns = file_spec["columns"]

            target_columns = ", ".join(
                columns + [
                    "SOURCE_FILE",
                    "SOURCE_ROW_NUMBER",
                ]
            )

            source_columns = ", ".join(
                f"${index}"
                for index in range(1, len(columns) + 1)
            )

            select_columns = f"""
                {source_columns},
                METADATA$FILENAME,
                METADATA$FILE_ROW_NUMBER
            """

            safe_file_name = file_name.replace("'", "''")

            safe_table = (
                f'{task_config["database"]}.'
                f'{task_config["bronze_schema"]}.'
                f'{file_spec["table"]}'
            )

            delete_sql = f"""
                DELETE FROM {safe_table}
                WHERE RIGHT(
                    SOURCE_FILE,
                    LENGTH('{safe_file_name}')
                ) = '{safe_file_name}'
            """

            cursor.execute(delete_sql)

            file_format = file_spec.get(
                "file_format",
                task_config["file_format"],
            )

            copy_sql = f"""
                COPY INTO {safe_table}
                ({target_columns})
                FROM (
                    SELECT
                        {select_columns}
                    FROM @{stage}/{stage_folder}/
                )
                FILES = ('{safe_file_name}')
                FILE_FORMAT = (
                    FORMAT_NAME = '{file_format}'
                )
                FORCE = TRUE
                ON_ERROR = 'ABORT_STATEMENT'
            """

            cursor.execute(copy_sql)
            connection.commit()

            print(f"Bronze ingestion completed: {file_name}")

        except Exception:
            connection.rollback()
            raise

        finally:
            cursor.close()
            connection.close()

    bronze_loads = ingest_file.expand(file_spec=file_specs)

    # ========================================================
    # 7. RUN TRANSFORMATIONS AFTER INGESTION
    # ========================================================

    @task
    def execute_sql_pipeline():

        task_config = read_config()
        settings = get_run_settings()

        sql_directory = Path(task_config["sql_directory"])

        if settings["load_mode"] == "daily":

            sql_files = [
                "03_Silver_Transformation.sql",
                "05_Gold_Transformation.sql",
            ]

        else:

            sql_files = [
                "03_Historical_Silver_Transformation.sql",
                "05_Historical_Gold_Transformation.sql",
            ]

        hook = SnowflakeHook(
            snowflake_conn_id=task_config["snowflake_connection_id"]
        )

        connection = hook.get_conn()
        cursor = connection.cursor()

        try:
            connection.autocommit(True)

            for file_name in sql_files:

                sql_file = sql_directory / file_name

                if not sql_file.is_file():
                    raise FileNotFoundError(
                        f"SQL file not found: {sql_file}"
                    )

                sql = sql_file.read_text(encoding="utf-8")

                if settings["run_date"]:
                    sql = sql.replace(
                        "{{RUN_DATE}}",
                        settings["run_date"],
                    )

                statements = hook.split_sql_string(sql)

                print(f"Executing transformation: {file_name}")

                for statement in statements:
                    if statement.strip():
                        cursor.execute(statement)

                print(f"Completed transformation: {file_name}")

        finally:
            cursor.close()
            connection.close()

    sql_pipeline = execute_sql_pipeline()

    # ========================================================
    # 8. DAILY SALES RECONCILIATION
    # ========================================================

    @task
    def reconcile_daily_sales():

        settings = get_run_settings()

        if settings["load_mode"] != "daily":
            print("Daily reconciliation skipped for historical mode.")
            return

        task_config = read_config()
        run_date = settings["run_date"]

        hook = SnowflakeHook(
            snowflake_conn_id=task_config["snowflake_connection_id"]
        )

        silver_table = (
            f'{task_config["database"]}.'
            f'{task_config["silver_schema"]}.'
            "POS_SALES_CLEAN"
        )

        gold_table = (
            f'{task_config["database"]}.'
            f'{task_config["gold_schema"]}.'
            "FCT_SALES"
        )

        date_dimension = (
            f'{task_config["database"]}.'
            f'{task_config["gold_schema"]}.'
            "DIM_DATE"
        )

        query = f"""
            WITH SILVER_TOTAL AS (
                SELECT
                    BUSINESS_DATE,
                    SUM(NET_AMOUNT) AS NET_SALES
                FROM {silver_table}
                WHERE BUSINESS_DATE = TO_DATE('{run_date}', 'YYYYMMDD')
                GROUP BY BUSINESS_DATE
            ),

            GOLD_TOTAL AS (
                SELECT
                    D.FULL_DATE AS BUSINESS_DATE,
                    SUM(F.NET_AMOUNT) AS NET_SALES
                FROM {gold_table} F
                JOIN {date_dimension} D
                    ON F.DATE_KEY = D.DATE_KEY
                WHERE D.FULL_DATE = TO_DATE('{run_date}', 'YYYYMMDD')
                  AND COALESCE(F.SOURCE_SYSTEM, 'DAILY') = 'DAILY'
                GROUP BY D.FULL_DATE
            )

            SELECT
                COALESCE(S.BUSINESS_DATE, G.BUSINESS_DATE),
                COALESCE(S.NET_SALES, 0),
                COALESCE(G.NET_SALES, 0),
                COALESCE(S.NET_SALES, 0)
                    - COALESCE(G.NET_SALES, 0)
            FROM SILVER_TOTAL S
            FULL OUTER JOIN GOLD_TOTAL G
                ON S.BUSINESS_DATE = G.BUSINESS_DATE
        """

        results = hook.get_records(query)

        if not results:
            raise ValueError(
                f"No reconciliation results for {run_date}."
            )

        for business_date, silver_total, gold_total, difference in results:

            print(
                f"Date: {business_date} | "
                f"Silver: {silver_total} | "
                f"Gold: {gold_total} | "
                f"Difference: {difference}"
            )

            if (
                difference is None
                or abs(float(difference)) > 0.01
            ):
                raise ValueError(
                    f"Sales reconciliation failed for {business_date}."
                )

        print(f"Daily reconciliation passed for {run_date}.")

    reconciliation = reconcile_daily_sales()

    # ========================================================
    # 9. TASK DEPENDENCIES
    # ========================================================

    database_setup >> wait_for_files
    wait_for_files >> bronze_loads
    bronze_loads >> sql_pipeline
    sql_pipeline >> reconciliation


assignment_2_3_pipeline()

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import ShortCircuitOperator, PythonOperator
from airflow.providers.snowflake.operators.snowflake import SnowflakeOperator
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
from airflow.utils.task_group import TaskGroup

from utils.helpers import DEFAULT_ARGS, table_has_rows
from utils.sql_queries import (
    CREATE_STG_LISTINGS,
    LOAD_STG_LISTINGS_NOOP,  # reemplazar por COPY INTO si usás stage
    CREATE_CORE_DIMS,
    MERGE_CORE_FACT_LISTINGS,
    CREATE_GOLD_MARTS_LISTINGS,
    CREATE_QA_COUNTS_LISTINGS,
)

# --- Ajustes para usar nombres calificados (DB.SCHEMA.OBJ) ---
DB = "AIRBNB_DWH"
SCHEMA_QA = f"{DB}.QA"
SCHEMA_STG = f"{DB}.STG"

def qa_check_fn(**context):
    hook = SnowflakeHook(snowflake_conn_id="snowflake_default")
    # vista QA normalizada (test, m1, m2, m3) usando nombre calificado
    rows = hook.get_records(f"SELECT test, m1, m2, m3 FROM {SCHEMA_QA}.TEST_SUMMARY")
    failures = [(t, m1, m2, m3) for (t, m1, m2, m3) in rows if any((m1 or 0) > 0 or (m2 or 0) > 0 or (m3 or 0) > 0)]
    if failures:
        raise Exception(f"QA checks failed: {failures}")

with DAG(
    dag_id="elt_listings",
    description="ELT listings: STG -> CORE -> GOLD -> QA (idempotente)",
    start_date=datetime(2025, 9, 1),
    schedule_interval="@daily",
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["elt", "listings"],
) as dag:

    start = EmptyOperator(task_id="start")

    # --- STAGING ---
    with TaskGroup(group_id="staging") as staging:
        create_stg = SnowflakeOperator(
            task_id="create_stg",
            snowflake_conn_id="snowflake_default",
            sql=CREATE_STG_LISTINGS,  # se asume que dentro ya referenciás AIRBNB_DWH.STG
        )
        load_stg = SnowflakeOperator(
            task_id="load_stg",
            snowflake_conn_id="snowflake_default",
            sql=LOAD_STG_LISTINGS_NOOP,  # idem
        )
        create_stg >> load_stg

    guard_has_data = ShortCircuitOperator(
        task_id="guard_has_stg_listings",
        python_callable=lambda: table_has_rows(f"{SCHEMA_STG}.LISTINGS"),  # <- calificado
    )

    # --- CORE ---
    with TaskGroup(group_id="core") as core:
        core_dims = SnowflakeOperator(
            task_id="create_core_dims",
            snowflake_conn_id="snowflake_default",
            sql=CREATE_CORE_DIMS,  # que ya crea en AIRBNB_DWH.CORE
        )
        upsert_fact = SnowflakeOperator(
            task_id="merge_fact_listings",
            snowflake_conn_id="snowflake_default",
            sql=MERGE_CORE_FACT_LISTINGS,
        )
        core_dims >> upsert_fact

    # --- GOLD ---
    with TaskGroup(group_id="gold") as gold:
        marts = SnowflakeOperator(
            task_id="create_gold_marts",
            snowflake_conn_id="snowflake_default",
            sql=CREATE_GOLD_MARTS_LISTINGS,
        )

    # --- QA counts (vistas de control) ---
    qa_counts = SnowflakeOperator(
        task_id="create_qa_counts",
        snowflake_conn_id="snowflake_default",
        sql=CREATE_QA_COUNTS_LISTINGS,
    )

    # --- QA check (falla si hay métricas > 0) ---
    qa_check = PythonOperator(
        task_id="qa_check",
        python_callable=qa_check_fn,
    )

    # --- Persistencia histórica de QA (idempotente) ---
    persist_qa_listings = SnowflakeOperator(
        task_id="persist_qa_listings",
        snowflake_conn_id="snowflake_default",
        sql=[
            f"""
            DELETE FROM {SCHEMA_QA}.TEST_RUNS
            WHERE dag_id='{{{{ dag.dag_id }}}}' AND run_id='{{{{ run_id }}}}';
            """,
            f"""
            INSERT INTO {SCHEMA_QA}.TEST_RUNS(dag_id, run_id, checked_at, test_group, m1, m2, m3)
            SELECT '{{{{ dag.dag_id }}}}', '{{{{ run_id }}}}', CURRENT_TIMESTAMP(), test, m1, m2, m3
            FROM {SCHEMA_QA}.TEST_SUMMARY;
            """
        ],
    )

    # --- (Opcional) debug: cuántas filas se insertaron en esta corrida ---
    debug_qa_insert = SnowflakeOperator(
        task_id="debug_qa_insert",
        snowflake_conn_id="snowflake_default",
        sql=f"""
            SELECT COUNT(*) AS rows_inserted_last_run
            FROM {SCHEMA_QA}.TEST_RUNS
            WHERE dag_id='{{{{ dag.dag_id }}}}' AND run_id='{{{{ run_id }}}}';
        """,
    )

    end = EmptyOperator(task_id="end", trigger_rule="all_done")

    # Orquestación
    start >> staging >> guard_has_data >> core >> gold >> qa_counts >> qa_check >> persist_qa_listings >> debug_qa_insert >> end
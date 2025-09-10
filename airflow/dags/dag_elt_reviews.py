
# -*- coding: utf-8 -*-
from datetime import datetime
from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import ShortCircuitOperator, PythonOperator
from airflow.providers.snowflake.operators.snowflake import SnowflakeOperator
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
from airflow.utils.task_group import TaskGroup

from utils.helpers import DEFAULT_ARGS, table_has_rows
from utils.sql_queries import (
    CREATE_REVIEWS_STAGE_AND_RAW,
    COPY_REVIEWS_RAW_FROM_STAGE,
    CREATE_STG_REVIEWS_TABULAR,
    CREATE_CORE_FACT_REVIEWS_MONTHLY,
    CREATE_GOLD_MART_REVIEWS,
    CREATE_QA_COUNTS_REVIEWS,
)

def qa_check_reviews_fn(**context):
    hook = SnowflakeHook(snowflake_conn_id="snowflake_default")
    rows = hook.get_records("SELECT test, m1, m2, m3 FROM QA.TEST_SUMMARY_REVIEWS")
    failing = [(t, m1, m2, m3) for (t, m1, m2, m3) in rows
               if any([(m1 or 0) > 0, (m2 or 0) > 0, (m3 or 0) > 0])]
    if failing:
        raise Exception(f"QA (reviews) failed: {failing}")

with DAG(
    dag_id="elt_reviews",
    description="ELT reviews (JSON): RAW -> STG -> CORE -> GOLD -> QA",
    start_date=datetime(2025, 9, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["elt", "reviews"],
) as dag:

    start = EmptyOperator(task_id="start")

    # STAGING
    with TaskGroup(group_id="staging") as staging:
        create_stage_raw = SnowflakeOperator(
            task_id="create_stage_and_raw",
            snowflake_conn_id="snowflake_default",
            sql=CREATE_REVIEWS_STAGE_AND_RAW,
        )
        copy_raw = SnowflakeOperator(
            task_id="copy_raw_from_stage",
            snowflake_conn_id="snowflake_default",
            sql=COPY_REVIEWS_RAW_FROM_STAGE,
        )
        to_tabular = SnowflakeOperator(
            task_id="to_tabular",
            snowflake_conn_id="snowflake_default",
            sql=CREATE_STG_REVIEWS_TABULAR,
        )
        create_stage_raw >> copy_raw >> to_tabular

    # Guardia: requiere que STG.REVIEWS tenga filas
    guard_has_data = ShortCircuitOperator(
        task_id="guard_has_stg_reviews",
        python_callable=lambda: table_has_rows("STG.REVIEWS"),
    )

    # CORE
    with TaskGroup(group_id="core") as core:
        fact_monthly = SnowflakeOperator(
            task_id="create_core_fact_reviews_monthly",
            snowflake_conn_id="snowflake_default",
            sql=CREATE_CORE_FACT_REVIEWS_MONTHLY,
        )

    # GOLD
    with TaskGroup(group_id="gold") as gold:
        mart_reviews = SnowflakeOperator(
            task_id="create_gold_reviews",
            snowflake_conn_id="snowflake_default",
            sql=CREATE_GOLD_MART_REVIEWS,
        )

    # QA: genera summary de métricas/controles
    qa = SnowflakeOperator(
        task_id="create_qa_counts_reviews",
        snowflake_conn_id="snowflake_default",
        sql=CREATE_QA_COUNTS_REVIEWS,
    )

    # Persistir snapshot de QA en QA.TEST_RUNS
    persist_qa_reviews = SnowflakeOperator(
        task_id="persist_qa_reviews",
        snowflake_conn_id="snowflake_default",
        sql=[
            """
            DELETE FROM QA.TEST_RUNS
            WHERE dag_id='{{ dag.dag_id }}' AND run_id='{{ run_id }}';
            """,
            """
            INSERT INTO QA.TEST_RUNS(dag_id, run_id, checked_at, test_group, m1, m2, m3)
            SELECT '{{ dag.dag_id }}', '{{ run_id }}', CURRENT_TIMESTAMP(), test, m1, m2, m3
            FROM QA.TEST_SUMMARY_REVIEWS;
            """
        ],
    )

    # Check final: si hay fallos en métricas, romper el DAG
    qa_check_reviews = PythonOperator(
        task_id="qa_check_reviews",
        python_callable=qa_check_reviews_fn,
    )

    end = EmptyOperator(task_id="end", trigger_rule="all_done")

    # Cadena completa
    start >> staging >> guard_has_data >> core >> gold >> qa >> persist_qa_reviews >> qa_check_reviews >> end

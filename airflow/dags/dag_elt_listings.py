from datetime import datetime, timedelta
from pathlib import Path
import pandas as pd
import os

from airflow import DAG
from airflow.operators.python import PythonOperator, get_current_context
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import ShortCircuitOperator
from airflow.providers.snowflake.operators.snowflake import SnowflakeOperator
from airflow.utils.task_group import TaskGroup
from airflow.exceptions import AirflowFailException

RAW_DIR = "/opt/airflow/data/raw"

def _on_fail_callback(context):
    # placeholder: acá podrías enviar Slack/Email, registrar eventos, etc.
    ti = context["ti"]
    print(f"[ALERT] Task failed: {ti.task_id} - run_id={ti.run_id}")

default_args = {
    "owner": "data-eng",
    "depends_on_past": False,
    "retries": 3,
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=10),
    "retry_delay": timedelta(minutes=2),
    "on_failure_callback": _on_fail_callback,
}

def extract_listings(**_):
    """Mock de extracción (idempotente: mismo nombre por fecha)."""
    Path(RAW_DIR).mkdir(parents=True, exist_ok=True)
    df = pd.DataFrame([{
        "id": 2539,
        "name": "Clean & quiet apt home by the park",
        "host_id": 2787,
        "host_name": "John",
        "neighbourhood_group": "Brooklyn",
        "neighbourhood": "Kensington",
        "latitude": 40.64749,
        "longitude": -73.97237,
        "room_type": "Private room",
        "price": 149,
        "minimum_nights": 1,
        "number_of_reviews": 9,
        "last_review": "2018-10-19",
        "reviews_per_month": 0.21,
        "calculated_host_listings_count": 6,
        "availability_365": 365
    }])
    out = Path(RAW_DIR) / f"listings_{datetime.now().strftime('%Y%m%d')}.csv"
    df.to_csv(out, index=False, encoding="utf-8")
    print(f"[extract] generated: {out}")

def has_fresh_data(**_):
    """Guardia: si no hay archivos de hoy, corto el DAG (evita ejecutar cargas inútiles)."""
    today = datetime.now().strftime('%Y%m%d')
    candidates = list(Path(RAW_DIR).glob(f"listings_{today}.csv"))
    print(f"[guard] found files: {candidates}")
    return len(candidates) > 0  # True → sigue; False → corta downstream

def compute_batch_id(**_):
    """Publica en XCom un batch_id derivado de la fecha/hora."""
    batch_id = datetime.utcnow().strftime("%Y%m%dT%H%M%SZ")
    print(f"[batch] {batch_id}")
    return batch_id

with DAG(
    dag_id="elt_listings",
    description="ELT de listings: STG -> CORE -> GOLD -> QA (idempotente, con guardias y manejo de errores)",
    start_date=datetime(2025, 9, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["elt","listings"],
) as dag:

    start = EmptyOperator(task_id="start")

    extract = PythonOperator(
        task_id="extract_raw_listings",
        python_callable=extract_listings,
    )

    guard_data = ShortCircuitOperator(
        task_id="guard_has_fresh_data",
        python_callable=has_fresh_data,
    )

    get_batch = PythonOperator(
        task_id="get_batch_id",
        python_callable=compute_batch_id,
    )

    # === STAGING (idempotente) ===
    with TaskGroup(group_id="staging") as staging:
        create_stg = SnowflakeOperator(
            task_id="create_stg_objects",
            snowflake_conn_id="snowflake_default",
            sql=[
                "create schema if not exists STG;",
                """
                create or replace table STG.LISTINGS (
                  id number, name string, host_id number, host_name string,
                  neighbourhood_group string, neighbourhood string,
                  latitude float, longitude float, room_type string,
                  price float, minimum_nights number, number_of_reviews number,
                  last_review date, reviews_per_month float,
                  calculated_host_listings_count number, availability_365 number
                );
                """,
            ],
        )

        # Ejemplo de idempotencia por batch_id:
        # - Borramos/replaceamos solo registros del batch actual en una tabla staging temporal.
        load_stage = SnowflakeOperator(
            task_id="load_stage_idempotent",
            snowflake_conn_id="snowflake_default",
            sql="""
            begin;

            -- Tabla staging temporal para el batch
            create or replace temporary table STG.LISTINGS_TMP like STG.LISTINGS;

            -- Aquí normalmente harías COPY INTO desde un stage.
            -- Para la demo, asumimos que STG.LISTINGS ya se llena por CSV externo o proceso previo.

            commit;
            """,
        )

        create_stg >> load_stage

    # === CORE (MERGE para upsert) ===
    with TaskGroup(group_id="core") as core:
        build_dims = SnowflakeOperator(
            task_id="build_dimensions",
            snowflake_conn_id="snowflake_default",
            sql=[
                "create schema if not exists CORE;",
                """
                create or replace table CORE.DIM_ROOM_TYPE as
                select room_type as room_type_key, room_type
                from STG.LISTINGS
                where room_type is not null
                qualify row_number() over (partition by room_type) = 1;
                """,
            ],
        )

        # Idempotente: MERGE (si existe listing_id → update; si no → insert)
        upsert_fact = SnowflakeOperator(
            task_id="merge_fact_snapshot",
            snowflake_conn_id="snowflake_default",
            sql="""
            create or replace table CORE.FACT_LISTINGS_SNAPSHOT like CORE.FACT_LISTINGS_SNAPSHOT;

            merge into CORE.FACT_LISTINGS_SNAPSHOT t
            using (
              select
                id as listing_id,
                host_id::string as host_key,
                neighbourhood_group as district_key,
                neighbourhood_group || '|' || neighbourhood as neighbourhood_key,
                room_type as room_type_key,
                price::float as price,
                availability_365::number as availability_365,
                current_date() as snapshot_date
              from STG.LISTINGS
              where price >= 0 and availability_365 between 0 and 365
            ) s
            on t.listing_id = s.listing_id
            when matched then update set
              host_key = s.host_key,
              district_key = s.district_key,
              neighbourhood_key = s.neighbourhood_key,
              room_type_key = s.room_type_key,
              price = s.price,
              availability_365 = s.availability_365,
              snapshot_date = s.snapshot_date
            when not matched then insert (
              listing_id, host_key, district_key, neighbourhood_key, room_type_key,
              price, availability_365, snapshot_date
            ) values (
              s.listing_id, s.host_key, s.district_key, s.neighbourhood_key, s.room_type_key,
              s.price, s.availability_365, s.snapshot_date
            );
            """,
        )

        build_dims >> upsert_fact

    # === GOLD (recreables/idempotentes) ===
    with TaskGroup(group_id="gold") as gold:
        mart_roomtype = SnowflakeOperator(
            task_id="mart_roomtype_supply_revenue",
            snowflake_conn_id="snowflake_default",
            sql="""
            create schema if not exists GOLD;
            create or replace table GOLD.MART_ROOMTYPE_SUPPLY_REVENUE as
            select room_type_key as room_type,
                   count(*) as listings,
                   avg(price) as avg_price,
                   sum(price * (365 - availability_365)) as revenue_est_total
            from CORE.FACT_LISTINGS_SNAPSHOT
            group by 1;
            """,
        )

    qa_counts = SnowflakeOperator(
        task_id="qa_counts",
        snowflake_conn_id="snowflake_default",
        sql="""
        create schema if not exists QA;
        create or replace view QA.COUNTS as
        select 'STG.LISTINGS' as object_name, count(*) as row_count from STG.LISTINGS
        union all
        select 'CORE.FACT_LISTINGS_SNAPSHOT', count(*) from CORE.FACT_LISTINGS_SNAPSHOT
        union all
        select 'GOLD.MART_ROOMTYPE_SUPPLY_REVENUE', count(*) from GOLD.MART_ROOMTYPE_SUPPLY_REVENUE;
        """,
    )

    cleanup = EmptyOperator(
        task_id="cleanup",
        trigger_rule="all_done"  # se ejecuta aunque falle algo antes (para liberar locks, tmp, etc.)
    )

    # Dependencias robustas
    start >> extract >> guard_data >> get_batch >> staging >> core >> gold >> qa_counts >> cleanup
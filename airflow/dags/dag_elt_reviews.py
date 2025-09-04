from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import ShortCircuitOperator
from airflow.providers.snowflake.operators.snowflake import SnowflakeOperator
from airflow.utils.task_group import TaskGroup

default_args = {
    "owner": "data-eng",
    "retries": 3,
    "retry_exponential_backoff": True,
    "retry_delay": timedelta(minutes=2),
    "max_retry_delay": timedelta(minutes=10),
    "depends_on_past": False,
}

def has_files_in_stage():
    # Guardia opcional: si querés validar que hay archivos en el stage antes de COPY.
    # Para simplificar devolvemos True. Podrías consultar con una query y usar Hook para contar archivos.
    return True

with DAG(
    dag_id="elt_reviews",
    description="ELT de reviews JSON (idempotente, guardias y QA)",
    start_date=datetime(2025, 9, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["elt","reviews"],
) as dag:

    start = EmptyOperator(task_id="start")

    guard_stage = ShortCircuitOperator(
        task_id="guard_has_files_in_stage",
        python_callable=has_files_in_stage,
    )

    with TaskGroup(group_id="staging") as staging:
        create_stage_ff = SnowflakeOperator(
            task_id="create_stage_and_file_formats",
            snowflake_conn_id="snowflake_default",
            sql=[
                "use schema STG;",
                """
                create or replace file format STG.JSON_STD
                  type = json
                  strip_outer_array = true;
                """,
                "create or replace stage STG.REVIEWS_STAGE file_format = STG.JSON_STD;",
                "create or replace table STG.REVIEWS_RAW (payload variant);",
            ],
        )

        copy_into_raw = SnowflakeOperator(
            task_id="copy_into_raw",
            snowflake_conn_id="snowflake_default",
            sql="""
            copy into STG.REVIEWS_RAW
            from @STG.REVIEWS_STAGE
            file_format = (format_name = STG.JSON_STD)
            on_error = 'CONTINUE';
            """,
        )

        to_tabular = SnowflakeOperator(
            task_id="to_tabular",
            snowflake_conn_id="snowflake_default",
            sql="""
            create or replace table STG.REVIEWS as
            select
              try_to_number( to_varchar(payload:"listing_id") )  as listing_id,
              try_to_date(   to_varchar(payload:"review_date") ) as review_date,
              try_to_number( to_varchar(payload:"reviewer_id") ) as reviewer_id
            from STG.REVIEWS_RAW
            where payload:"listing_id" is not null;
            """,
        )

        create_stage_ff >> copy_into_raw >> to_tabular

    with TaskGroup(group_id="core") as core:
        fact_monthly = SnowflakeOperator(
            task_id="fact_reviews_monthly",
            snowflake_conn_id="snowflake_default",
            sql="""
            create or replace table CORE.FACT_REVIEWS_MONTHLY as
            select
              listing_id,
              date_trunc(month, review_date) as month,
              count(*) as reviews_count
            from STG.REVIEWS
            group by 1,2;
            """,
        )

    with TaskGroup(group_id="gold") as gold:
        mart_reviews_district = SnowflakeOperator(
            task_id="mart_reviews_by_district_month",
            snowflake_conn_id="snowflake_default",
            sql="""
            create or replace table GOLD.MART_REVIEWS_BY_DISTRICT_MONTH as
            select
              d.district_name,
              fr.month,
              sum(fr.reviews_count) as total_reviews
            from CORE.FACT_REVIEWS_MONTHLY fr
            join CORE.FACT_LISTINGS_SNAPSHOT f on fr.listing_id = f.listing_id
            join CORE.DIM_NEIGHBOURHOOD n on f.neighbourhood_key = n.neighbourhood_key
            join CORE.DIM_DISTRICT d on n.district_key = d.district_key
            group by 1,2
            order by 2,1;
            """,
        )

    qa_counts = SnowflakeOperator(
        task_id="qa_counts_reviews",
        snowflake_conn_id="snowflake_default",
        sql="""
        create schema if not exists QA;
        create or replace view QA.COUNTS_REVIEWS as
        select 'STG.REVIEWS' as object_name, count(*) as row_count from STG.REVIEWS
        union all
        select 'CORE.FACT_REVIEWS_MONTHLY', count(*) from CORE.FACT_REVIEWS_MONTHLY
        union all
        select 'GOLD.MART_REVIEWS_BY_DISTRICT_MONTH', count(*) from GOLD.MART_REVIEWS_BY_DISTRICT_MONTH;
        """,
    )

    end = EmptyOperator(task_id="end", trigger_rule="all_done")

    start >> guard_stage >> staging >> core >> gold >> qa_counts >> end
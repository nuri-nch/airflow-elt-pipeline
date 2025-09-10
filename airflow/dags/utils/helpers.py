# -*- coding: utf-8 -*-
from datetime import timedelta
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook


def on_fail_callback(context):
    """Callback simple para logging/alerta en fallos."""
    ti = context["ti"]
    print(f"[ALERT] Task failed: {ti.task_id} - run_id={ti.run_id}")

def table_has_rows(table: str, conn_id: str = "snowflake_default") -> bool:
    """Devuelve True si la tabla tiene al menos 1 fila (guardia ShortCircuit)."""
    hook = SnowflakeHook(snowflake_conn_id=conn_id)
    rows = hook.get_first(f"select count(*) from {table}")
    count = rows[0] if rows else 0
    print(f"[guard] {table} rows={count}")
    return count > 0

DEFAULT_ARGS = {
    "owner": "data-eng",
    "depends_on_past": False,
    "retries": 3,
    "retry_exponential_backoff": True,
    "retry_delay": timedelta(minutes=2),
    "max_retry_delay": timedelta(minutes=10),
    "on_failure_callback": on_fail_callback,
}

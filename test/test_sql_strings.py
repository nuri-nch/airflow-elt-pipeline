from airflow.dags.utils import sql_queries as q

def test_queries_present():
    required = [
        "CREATE_STG_LISTINGS", "CREATE_CORE_DIMS", "MERGE_CORE_FACT_LISTINGS",
        "CREATE_GOLD_MARTS_LISTINGS", "CREATE_QA_COUNTS_LISTINGS",
        "CREATE_REVIEWS_STAGE_AND_RAW", "COPY_REVIEWS_RAW_FROM_STAGE",
        "CREATE_STG_REVIEWS_TABULAR", "CREATE_CORE_FACT_REVIEWS_MONTHLY",
        "CREATE_GOLD_MART_REVIEWS", "CREATE_QA_COUNTS_REVIEWS",
    ]
    for name in required:
        assert hasattr(q, name), f"Falta query {name}"
        val = getattr(q, name)
        assert isinstance(val, str) and len(val) > 5, f"Query vacía: {name}"

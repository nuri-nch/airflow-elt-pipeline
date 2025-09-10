import pathlib

def test_layout():
    must_exist = [
        "airflow/dags/dag_elt_listings.py",
        "airflow/dags/dag_elt_reviews.py",
        "airflow/dags/utils/sql_queries.py",
        "airflow/dags/utils/helpers.py",
        ".github/workflows/ci.yml",
        ".github/workflows/image.yml",
    ]
    for p in must_exist:
        assert pathlib.Path(p).exists(), f"Falta {p}"

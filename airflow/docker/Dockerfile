FROM apache/airflow:2.9.3-python3.10

USER root
RUN apt-get update && apt-get install -y --no-install-recommends \
    curl ca-certificates && rm -rf /var/lib/apt/lists/*
USER airflow

COPY --chown=airflow:0 docker/requirements.txt /requirements.txt
RUN pip install --no-cache-dir -r /requirements.txt

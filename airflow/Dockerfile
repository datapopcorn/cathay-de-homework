FROM apache/airflow:2.10.5-python3.11

USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends git \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

# Create an isolated virtualenv for dbt-core + dbt-duckdb to avoid any dependency
# conflict with Apache Airflow 2.10 constraints. Pin the exact same duckdb version
# in both Airflow Python and dbt-venv to guarantee storage format compatibility.
RUN python -m venv /opt/dbt-venv \
    && /opt/dbt-venv/bin/pip install --no-cache-dir --upgrade pip \
    && /opt/dbt-venv/bin/pip install --no-cache-dir \
        duckdb==1.1.3 \
        dbt-core==1.9.2 \
        dbt-duckdb==1.9.2 \
    && chown -R airflow:root /opt/dbt-venv

USER airflow
RUN pip install --no-cache-dir duckdb==1.1.3

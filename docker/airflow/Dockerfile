# Airflow image + a separate virtualenv for the pipeline itself.
#
# Why two Python environments:
#   Airflow pins its own versions of SQLAlchemy, pandas etc. The pipeline needs
#   different ones (SQLAlchemy 2.1, pandas 3, dbt-duckdb). Installing both into one
#   environment would break one of them. So the pipeline gets /opt/pipeline_venv
#   and the DAG calls its python / dbt by full path.
FROM apache/airflow:3.3.2-python3.12

USER root
COPY requirements.txt /tmp/pipeline-requirements.txt
RUN python -m venv /opt/pipeline_venv \
 && /opt/pipeline_venv/bin/pip install --no-cache-dir -r /tmp/pipeline-requirements.txt \
 && chown -R airflow:0 /opt/pipeline_venv \
 && rm /tmp/pipeline-requirements.txt

USER airflow

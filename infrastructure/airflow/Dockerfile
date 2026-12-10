FROM apache/airflow:3.4.0-python3.11

USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        ca-certificates \
        ca-certificates-java \
        openjdk-21-jre-headless \
        which \
    && update-ca-certificates -f \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

USER airflow
RUN pip install --no-cache-dir \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-3.4.0/constraints-3.11.txt" \
    "apache-airflow-providers-apache-spark==6.3.4" \
    "apache-airflow-providers-fab==3.10.2" \
    "apache-airflow-providers-standard==1.21.0" \
    "python-dotenv==1.2.4"

RUN pip install --no-cache-dir \
    "clickhouse-connect==1.13.0" \
    "pyarrow==26.0.1" \
    "pyspark==4.3.0" \
    "confluent-kafka==2.16.2" \
    "alpaca-py==0.45.0" \
    "pydantic==2.14.4" \
    "prometheus-client==0.24.1"

COPY --chown=airflow:root dags/ /opt/airflow/dags/

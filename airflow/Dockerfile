FROM apache/airflow:2.9.3-python3.11

USER root

# Java 17 JRE is required for PySpark (openjdk-11 not available on bookworm)
RUN apt-get update \
 && apt-get install -y --no-install-recommends \
        openjdk-17-jre-headless \
        gcc g++ libpq-dev curl git \
 && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64

# Pre-download Spark/Iceberg JARs so containers never hit Maven at runtime.
# Versions must stay in sync with spark_factory.py constants.
RUN mkdir -p /opt/spark-jars && \
    BASE=https://repo1.maven.org/maven2 && \
    curl -fsSL -o /opt/spark-jars/iceberg-spark-runtime.jar \
        "${BASE}/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.6.1/iceberg-spark-runtime-3.5_2.12-1.6.1.jar" && \
    curl -fsSL -o /opt/spark-jars/iceberg-aws-bundle.jar \
        "${BASE}/org/apache/iceberg/iceberg-aws-bundle/1.6.1/iceberg-aws-bundle-1.6.1.jar"


USER airflow

COPY requirements.txt /requirements.txt
RUN pip install --no-cache-dir \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-2.9.3/constraints-3.11.txt" \
    -r /requirements.txt

# spark/ jobs and scripts/ are mounted at /opt/spark and /opt/scripts.
# Both must be on PYTHONPATH so Airflow workers can import them.
ENV PYTHONPATH="/opt:/opt/spark"

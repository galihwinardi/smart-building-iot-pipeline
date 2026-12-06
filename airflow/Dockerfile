# Ambil instalasi Spark 3.5.3 + seluruh JAR offline (Kafka, Postgres, Hadoop-AWS)
# dari image yang sudah dibangun pada Tahap 3.
FROM smartbuilding-spark:3.5.3 AS spark-base

FROM apache/airflow:2.10.4-python3.11

USER root

# Install Java Runtime untuk menjalankan spark-submit dari dalam task Airflow
RUN apt-get update \
    && apt-get install -y --no-install-recommends default-jre-headless procps \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

COPY --from=spark-base /opt/spark /opt/spark

ENV JAVA_HOME=/usr/lib/jvm/default-java
ENV SPARK_HOME=/opt/spark
ENV PATH="${SPARK_HOME}/bin:${PATH}"

USER airflow

COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

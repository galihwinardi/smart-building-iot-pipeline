FROM apache/spark:3.5.3-python3

USER root

WORKDIR /opt/spark/app

# 1. Dependensi Python untuk koneksi PostgreSQL, metrik Prometheus, dan batch REST API
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# 2. Unduh JAR konektor (Kafka, PostgreSQL JDBC, Hadoop S3A/MinIO) saat build
#    agar saat demo tidak perlu internet dan startup Spark jauh lebih cepat.
RUN /opt/spark/bin/spark-submit \
      --conf spark.jars.ivy=/tmp/.ivy2 \
      --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,org.postgresql:postgresql:42.7.4,org.apache.hadoop:hadoop-aws:3.3.4 \
      /opt/spark/examples/src/main/python/pi.py 1 \
    && cp /tmp/.ivy2/jars/*.jar /opt/spark/jars/ \
    && rm -rf /tmp/.ivy2

# 3. Direktori checkpoint & jobs milik user non-root `spark`
RUN mkdir -p /opt/spark/checkpoints /opt/spark/jobs \
    && chown -R spark:spark /opt/spark/app /opt/spark/checkpoints /opt/spark/jobs

USER spark

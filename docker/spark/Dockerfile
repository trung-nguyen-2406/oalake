# Image Spark dùng cho: job Spark (driver + executor), History Server, và Job tải dữ liệu.
# Jar được tải sẵn vào image để mỗi lần chạy không phụ thuộc Maven.
FROM apache/spark:3.5.7-scala2.12-java17-python3-ubuntu

USER root
ARG ICEBERG_VERSION=1.10.0
ARG GCS_CONNECTOR_VERSION=hadoop3-2.2.21
ARG PG_JDBC_VERSION=42.7.4

# Iceberg runtime cho Spark 3.5 / Scala 2.12
ADD https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/${ICEBERG_VERSION}/iceberg-spark-runtime-3.5_2.12-${ICEBERG_VERSION}.jar /opt/spark/jars/
# Hadoop connector để Spark đọc/ghi gs://
ADD https://repo1.maven.org/maven2/com/google/cloud/bigdataoss/gcs-connector/${GCS_CONNECTOR_VERSION}/gcs-connector-${GCS_CONNECTOR_VERSION}-shaded.jar /opt/spark/jars/
# JDBC driver cho Iceberg JDBC catalog (PostgreSQL)
ADD https://repo1.maven.org/maven2/org/postgresql/postgresql/${PG_JDBC_VERSION}/postgresql-${PG_JDBC_VERSION}.jar /opt/spark/jars/

RUN chmod 644 /opt/spark/jars/*.jar \
 && pip3 install --no-cache-dir "google-cloud-storage==2.18.2"

USER spark

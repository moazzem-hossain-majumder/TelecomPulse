FROM spark_runtime AS spark
FROM apache/airflow:3.2.2-python3.12@sha256:bbe58e3204d550ab98dbf738a42c0e6663c455357ecd0e2d1440ef9cb6a75f00
USER root
COPY --from=spark /opt/java/openjdk /opt/java/openjdk
COPY --from=spark /opt/spark /opt/spark
RUN python -m venv /opt/pipeline && /opt/pipeline/bin/pip install --no-cache-dir boto3==1.40.70 python-dotenv==1.2.1 "psycopg[binary]==3.2.9" \
    && mkdir -p /opt/airflow/state && chown 185:0 /opt/airflow/state && chmod 0770 /opt/airflow/state
COPY start.sh /opt/telecompulse/start.sh
ENV JAVA_HOME=/opt/java/openjdk SPARK_HOME=/opt/spark PYSPARK_PYTHON=/opt/pipeline/bin/python
USER airflow

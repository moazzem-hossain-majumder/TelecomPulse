FROM apache/spark:3.5.7-scala2.12-java17-python3-ubuntu@sha256:7897b9a69efa94caccc52579e310a2fe68fb75b88a3d55b97b31568e5e233176
USER root
COPY install-jars.py /tmp/install-jars.py
RUN python3 /tmp/install-jars.py && mkdir -p /project/locks && chown 185:0 /project/locks
RUN python3 -m pip install --no-cache-dir "psycopg[binary]==3.2.9"
USER 185
ENV PYTHONPATH=/project
WORKDIR /project
ENTRYPOINT ["/opt/spark/bin/spark-submit","--master","local[2]","--driver-memory","1200m","/project/src/transformations/lakehouse.py"]

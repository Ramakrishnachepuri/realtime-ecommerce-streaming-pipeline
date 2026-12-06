FROM apache/spark:3.5.3-scala2.12-java17-python3-ubuntu

USER root
RUN pip install --no-cache-dir psycopg2-binary==2.9.10 \
    && mkdir -p /data /app /tmp/.ivy2 \
    && chown -R spark:spark /data /app /tmp/.ivy2

WORKDIR /app
COPY src/ /app/src/
ENV PYTHONPATH=/app/src \
    TZ=UTC

USER spark
# Kafka connector is resolved from Maven Central on first start and cached in /tmp/.ivy2.
CMD ["/opt/spark/bin/spark-submit", \
     "--master", "local[*]", \
     "--packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3", \
     "--conf", "spark.jars.ivy=/tmp/.ivy2", \
     "--conf", "spark.sql.session.timeZone=UTC", \
     "/app/src/ecom_pipeline/streaming_job.py"]

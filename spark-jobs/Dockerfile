FROM apache/spark:3.5.3-python3

USER root
RUN pip3 install --no-cache-dir psycopg2-binary==2.9.10 \
 && mkdir -p /checkpoints /ivy /app \
 && chown -R spark:spark /checkpoints /ivy /app

USER spark
WORKDIR /app

# Download the Kafka connector at build time, so starting the container needs no internet access.
RUN touch /tmp/noop.py \
 && /opt/spark/bin/spark-submit --master "local[1]" \
      --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 \
      --conf spark.jars.ivy=/ivy /tmp/noop.py

COPY --chown=spark:spark wiki_stats_job.py /app/wiki_stats_job.py

ENTRYPOINT ["/opt/spark/bin/spark-submit", \
  "--master", "local[2]", \
  "--driver-memory", "768m", \
  "--packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3", \
  "--conf", "spark.jars.ivy=/ivy", \
  "--conf", "spark.sql.shuffle.partitions=4", \
  "/app/wiki_stats_job.py"]
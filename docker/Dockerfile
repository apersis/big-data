# Image commune : spark-master, spark-workers, spark-history, jupyter (driver), init, producer,
# stream-job, dashboard. Même Spark (3.5.0) et même Python (3.11) partout : un job lancé depuis
# n'importe quel conteneur tourne à l'identique. Contexte de build : la racine du dépôt.
FROM jupyter/pyspark-notebook:latest

RUN pip install --no-cache-dir kafka-python==2.3.3 requests hdfs==2.7.3 streamlit==1.68.0 "numpy<2"

USER root
# curl pour init.sh et les healthchecks.
# /data/raw (téléchargements) et /opt/spark-events (historique Spark) appartiennent à jovyan :
# les volumes nommés montés à ces endroits héritent de ces droits.
RUN apt-get update && apt-get install -y --no-install-recommends curl \
 && rm -rf /var/lib/apt/lists/* \
 && mkdir -p /data/raw /opt/spark-events \
 && chown -R ${NB_UID}:${NB_GID} /data /opt/spark-events

# Même configuration que celle montée au lancement (conf/) : elle sert ici à télécharger le
# connecteur Kafka à la construction plutôt qu'à chaque job.
COPY conf/ ${SPARK_HOME}/conf/
USER ${NB_UID}

RUN export PYTHONPATH="${SPARK_HOME}/python:$(ls ${SPARK_HOME}/python/lib/py4j-*-src.zip)" \
 && python -c "from pyspark.sql import SparkSession; SparkSession.builder.master('local[1]').config('spark.eventLog.enabled', 'false').getOrCreate().stop()" \
 && ls ~/.ivy2/jars | grep -q spark-sql-kafka

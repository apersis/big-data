"""Partie B : Spark Structured Streaming. Topic Kafka trends_live -> HDFS.

Deux requêtes tournent en même temps sur le même topic :

  1. /datalake/stream/trends_live      une ligne par tendance reçue, aux colonnes communes de l'archive
                                       (voir spark_jobs/datalake.py) : on peut faire un unionByName.
  2. /datalake/stream/trends_windows   fenêtres de 15 minutes : pour chaque tendance, dans combien de
                                       pays elle est apparue pendant ces 15 minutes, et son volume max.
                                       Une tendance vue dans plusieurs pays en même temps = sujet mondial.

Lancé automatiquement par le service stream-job du docker-compose. À la main :
    docker compose exec jupyter spark-submit --master spark://spark-master:7077 \
        --conf spark.cores.max=1 --executor-memory 1g work/streaming/stream_to_hdfs.py
"""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "spark_jobs"))

from pyspark.sql import functions as F
from pyspark.sql import types as T

import datalake as dl
from clean_trends import normaliser_tendance

STREAM_WINDOWS = f"{dl.DATALAKE}/stream/trends_windows"

SCHEMA_MESSAGE = T.StructType([
    T.StructField("geo", T.StringType()),
    T.StructField("title", T.StringType()),
    T.StructField("approx_traffic", T.LongType()),
    T.StructField("pub_date", T.StringType()),
    T.StructField("fetched_at", T.StringType()),
])

FORMAT_ISO = "yyyy-MM-dd'T'HH:mm:ssX"


def lire_kafka(spark):
    """Messages JSON du topic -> colonnes typées."""
    messages = (spark.readStream.format("kafka")
                .option("kafka.bootstrap.servers", dl.KAFKA_BOOTSTRAP)
                .option("subscribe", dl.TOPIC_LIVE)
                .option("startingOffsets", "earliest")
                .option("failOnDataLoss", "false")
                .load())
    return (messages
            .select(F.from_json(F.col("value").cast("string"), SCHEMA_MESSAGE).alias("m"),
                    F.col("timestamp").alias("kafka_ts"))
            .select("m.*", "kafka_ts")
            .where(F.col("title").isNotNull())
            .withColumn("trend", normaliser_tendance(F.col("title")))
            .withColumn("start_ts", F.to_timestamp("pub_date", FORMAT_ISO))
            .withColumn("fetched_ts", F.to_timestamp("fetched_at", FORMAT_ISO)))


def requete_live(messages):
    """1 : chaque tendance reçue, au format commun de l'archive."""
    live = (messages
            .withWatermark("start_ts", "2 days")
            .dropDuplicates(["geo", "title", "start_ts"])   # au cas où le producteur redémarre
            .select(
                "trend",
                F.col("title").alias("trend_raw"),
                F.col("geo").alias("location"),
                F.split("geo", "-").getItem(0).alias("country"),
                "start_ts",
                F.col("approx_traffic").alias("search_volume_lower"),
                F.lit("live").alias("source"),
                "fetched_ts",
                "kafka_ts",
            ))
    return (live.writeStream
            .queryName("trends_live")
            .format("parquet")
            .option("path", dl.STREAM_TRENDS)
            .option("checkpointLocation", f"{dl.CHECKPOINTS}/trends_live")
            .outputMode("append")
            .trigger(processingTime="1 minute")
            .start())


def requete_fenetres(messages):
    """2 : fenêtres de 15 min sur l'heure de collecte. Une ligne par (fenêtre, tendance).

    En mode append, une fenêtre est écrite une seule fois, quand elle est terminée
    (fin de fenêtre + 5 min de retard toléré) : compter ~20 à 25 min avant les premières lignes.
    collect_set ignore les doublons : un producteur qui redémarre ne gonfle pas le nombre de pays.
    """
    fenetres = (messages
                .withWatermark("fetched_ts", "5 minutes")
                .groupBy(F.window("fetched_ts", "15 minutes"), "trend")
                .agg(F.collect_set("geo").alias("countries"),
                     F.max("approx_traffic").alias("max_volume"))
                .select(
                    F.col("window.start").alias("window_start"),
                    F.col("window.end").alias("window_end"),
                    "trend",
                    F.size("countries").alias("n_countries"),
                    F.array_join(F.array_sort("countries"), ",").alias("countries"),
                    "max_volume",
                ))
    return (fenetres.writeStream
            .queryName("trends_windows")
            .format("parquet")
            .option("path", STREAM_WINDOWS)
            .option("checkpointLocation", f"{dl.CHECKPOINTS}/trends_windows")
            .outputMode("append")
            .trigger(processingTime="1 minute")
            .start())


def main():
    spark = dl.session("stream_trends_live")
    spark.conf.set("spark.sql.shuffle.partitions", "4")

    messages = lire_kafka(spark)
    requete_live(messages)
    requete_fenetres(messages)
    spark.streams.awaitAnyTermination()   # si une requête plante, le conteneur redémarre (restart: on-failure)


if __name__ == "__main__":
    main()

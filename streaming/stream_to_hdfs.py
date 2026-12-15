"""Partie B : Spark Structured Streaming. Topic Kafka trends_live -> HDFS /datalake/stream/trends_live.

Les messages sont mis au format des colonnes communes de l'archive (voir spark_jobs/datalake.py),
pour qu'on puisse comparer live et historique avec un simple unionByName.

Lancé automatiquement par le service stream-job du docker-compose. À la main :
    docker compose exec jupyter spark-submit --master spark://spark-master:7077 \
        --conf spark.cores.max=1 --executor-memory 1g work/streaming/stream_to_hdfs.py

TODO (B) : une deuxième requête avec des fenêtres glissantes (top des 15 dernières minutes,
tendances présentes dans plusieurs pays en même temps), écrite dans un topic Kafka ou dans HDFS.
"""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "spark_jobs"))

from pyspark.sql import functions as F
from pyspark.sql import types as T

import datalake as dl
from clean_trends import normaliser_tendance

SCHEMA_MESSAGE = T.StructType([
    T.StructField("geo", T.StringType()),
    T.StructField("title", T.StringType()),
    T.StructField("approx_traffic", T.LongType()),
    T.StructField("pub_date", T.StringType()),
    T.StructField("fetched_at", T.StringType()),
])

FORMAT_ISO = "yyyy-MM-dd'T'HH:mm:ssX"


def main():
    spark = dl.session("stream_trends_live")
    spark.conf.set("spark.sql.shuffle.partitions", "4")

    messages = (spark.readStream.format("kafka")
                .option("kafka.bootstrap.servers", dl.KAFKA_BOOTSTRAP)
                .option("subscribe", dl.TOPIC_LIVE)
                .option("startingOffsets", "earliest")
                .option("failOnDataLoss", "false")
                .load())

    live = (messages
            .select(F.from_json(F.col("value").cast("string"), SCHEMA_MESSAGE).alias("m"),
                    F.col("timestamp").alias("kafka_ts"))
            .select("m.*", "kafka_ts")
            .withColumn("start_ts", F.to_timestamp("pub_date", FORMAT_ISO))
            .withColumn("fetched_ts", F.to_timestamp("fetched_at", FORMAT_ISO))
            .withWatermark("start_ts", "2 days")
            .dropDuplicates(["geo", "title", "start_ts"])   # au cas où le producteur redémarre
            .select(
                normaliser_tendance(F.col("title")).alias("trend"),
                F.col("title").alias("trend_raw"),
                F.col("geo").alias("location"),
                F.split("geo", "-").getItem(0).alias("country"),
                "start_ts",
                F.col("approx_traffic").alias("search_volume_lower"),
                F.lit("live").alias("source"),
                "fetched_ts",
                "kafka_ts",
            ))

    requete = (live.writeStream
               .format("parquet")
               .option("path", dl.STREAM_TRENDS)
               .option("checkpointLocation", f"{dl.CHECKPOINTS}/trends_live")
               .outputMode("append")
               .trigger(processingTime="1 minute")
               .start())
    requete.awaitTermination()


if __name__ == "__main__":
    main()

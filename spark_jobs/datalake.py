"""Contrat commun : chemins du data lake et colonnes partagées entre batch, streaming et dashboard.

Toute modification ici se décide à trois : les autres parties du projet en dépendent.

    /datalake/raw/google_trends_archive/   fichiers tels que téléchargés (init.sh)
        trends/*.csv                         le CSV de l'archive (ou un échantillon)
        locations/Trends_LocationList.csv    code -> nom de pays / région
        archives/daily_compressed.zip        archive brute, jamais ouverte
    /datalake/clean/trends/                 Parquet nettoyé, partitionné year=/month=   (clean_trends.py)
    /datalake/clean/locations/              Parquet                                      (clean_trends.py)
    /datalake/stream/trends_live/           Parquet alimenté en continu depuis Kafka     (stream_to_hdfs.py)
    /datalake/gold/<table>/                 agrégats pour le dashboard, petits fichiers  (aggregations.py)
    /datalake/quality/<table>/              rapport qualité et couverture par mois       (clean_trends.py)
    /datalake/checkpoints/<job>/            checkpoints Spark Streaming
"""
import os

DATALAKE = os.environ.get("DATALAKE", "hdfs://namenode:9000/datalake").rstrip("/")

RAW = f"{DATALAKE}/raw/google_trends_archive"
RAW_TRENDS = f"{RAW}/trends"
RAW_LOCATIONS = f"{RAW}/locations/Trends_LocationList.csv"

CLEAN_TRENDS = f"{DATALAKE}/clean/trends"
CLEAN_LOCATIONS = f"{DATALAKE}/clean/locations"

STREAM_TRENDS = f"{DATALAKE}/stream/trends_live"
CHECKPOINTS = f"{DATALAKE}/checkpoints"

GOLD = f"{DATALAKE}/gold"
QUALITY = f"{DATALAKE}/quality"

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC_LIVE = "trends_live"

# Colonnes communes à /clean/trends (source = "archive") et /stream/trends_live (source = "live") :
# on peut faire un unionByName des deux sur ces colonnes.
COLONNES_COMMUNES = ["trend", "location", "country", "start_ts", "search_volume_lower", "source"]


def gold(table):
    return f"{GOLD}/{table}"


def quality(table):
    return f"{QUALITY}/{table}"


def session(nom):
    from pyspark.sql import SparkSession

    return (SparkSession.builder.appName(nom)
            .config("spark.sql.session.timeZone", "UTC")
            .getOrCreate())

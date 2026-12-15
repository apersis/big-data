"""Partie A : brut -> propre. CSV de l'archive (HDFS /raw) -> Parquet partitionné (HDFS /clean).

Ce que fait le job :
  - lecture avec un schéma explicite (l'inférence relirait les 5,5 Go une fois de plus)
  - dates texte -> timestamps UTC
  - normalisation de la tendance (minuscules, sans guillemets autour) pour comparer archive et live
  - country = pays de la location (RU-MOS -> RU, 602 -> US), is_subregion pour ne pas compter deux fois
  - jointure avec la table des locations (noms lisibles)
  - dédoublonnage sur (trends, location, episode_id)
  - écriture Parquet partitionnée par year / month

Lancement (depuis la racine du dépôt) :
    docker compose exec jupyter spark-submit --master spark://spark-master:7077 \
        --conf spark.cores.max=3 --executor-memory 3g work/spark_jobs/clean_trends.py
"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from pyspark.sql import functions as F
from pyspark.sql import types as T

import datalake as dl

# Ordre et noms exacts de l'en-tête du CSV (vérifiés sur googletrendarchive_preprocessed_131126.csv)
SCHEMA_BRUT = T.StructType([
    T.StructField("trends", T.StringType()),
    T.StructField("location", T.StringType()),
    T.StructField("episode_id", T.IntegerType()),
    T.StructField("start_time", T.StringType()),
    T.StructField("end_time", T.StringType()),
    T.StructField("first_collection_date", T.DateType()),
    T.StructField("last_collection_date", T.DateType()),
    T.StructField("n_days_observed", T.IntegerType()),
    T.StructField("total_occurrences", T.IntegerType()),
    T.StructField("search_volume_lower", T.DoubleType()),
    T.StructField("n_queries", T.IntegerType()),
    T.StructField("trend_breakdown", T.StringType()),
    T.StructField("collection_date", T.DateType()),
    T.StructField("times_were_swapped", T.BooleanType()),
    T.StructField("duration_minutes", T.DoubleType()),
    T.StructField("duration_is_estimate", T.BooleanType()),
    T.StructField("duration_hours", T.DoubleType()),
    T.StructField("year", T.IntegerType()),
    T.StructField("month", T.IntegerType()),
    T.StructField("weekday", T.StringType()),
])

FORMAT_ISO = "yyyy-MM-dd'T'HH:mm:ssX"


def normaliser_tendance(col):
    """'"67"' -> '67', '  Iran War ' -> 'iran war'. Même règle côté streaming."""
    return F.lower(F.trim(F.regexp_replace(col, r'^"+|"+$', "")))


def pays_de(location):
    """Code pays d'une location. Trois formats dans Trends_LocationList.csv :
    'FR' (126 pays), 'RU-MOS' / 'US-CA' (régions : préfixe), '602' (210 métropoles US, codes DMA)."""
    return (F.when(location.rlike("^[0-9]+$"), F.lit("US"))
            .otherwise(F.split(location, "-").getItem(0)))


def main():
    spark = dl.session("clean_trends")
    spark.conf.set("spark.sql.shuffle.partitions", "64")

    brut = (spark.read
            .option("header", True)
            .option("enforceSchema", False)   # échoue si l'en-tête ne correspond plus au schéma
            .option("quote", '"')
            .option("escape", '"')            # guillemets doublés : """67"""
            .option("mode", "PERMISSIVE")
            .schema(SCHEMA_BRUT)
            .csv(dl.RAW_TRENDS))

    locations = (spark.read.option("header", True).csv(dl.RAW_LOCATIONS)
                 .select(F.col("tag").alias("code"), F.col("location").alias("nom")))
    pays = locations.filter(F.col("code").rlike("^[A-Z]{2}$"))

    propre = (brut
              .filter(F.col("trends").isNotNull() & F.col("location").isNotNull())
              .dropDuplicates(["trends", "location", "episode_id"])
              .withColumn("trend", normaliser_tendance(F.col("trends")))
              .withColumn("start_ts", F.to_timestamp("start_time", FORMAT_ISO))
              .withColumn("end_ts", F.to_timestamp("end_time", FORMAT_ISO))
              .withColumn("country", pays_de(F.col("location")))
              .withColumn("is_subregion", F.col("location") != F.col("country"))
              .withColumn("search_volume_lower", F.col("search_volume_lower").cast("long"))
              .withColumn("related_queries", F.split("trend_breakdown", ","))
              .withColumn("source", F.lit("archive"))
              .join(F.broadcast(locations.withColumnRenamed("code", "location")
                                .withColumnRenamed("nom", "location_name")), "location", "left")
              .join(F.broadcast(pays.withColumnRenamed("code", "country")
                                .withColumnRenamed("nom", "country_name")), "country", "left")
              .select(
                  "trend", F.col("trends").alias("trend_raw"),
                  "location", "location_name", "country", "country_name", "is_subregion",
                  "episode_id", "start_ts", "end_ts", "duration_hours", "duration_is_estimate",
                  "search_volume_lower", "n_queries", "related_queries",
                  "n_days_observed", "total_occurrences", "weekday", "source",
                  "year", "month",
              ))

    (propre.repartition("year", "month")
     .write.mode("overwrite").partitionBy("year", "month").parquet(dl.CLEAN_TRENDS))
    locations.write.mode("overwrite").parquet(dl.CLEAN_LOCATIONS)

    relu = spark.read.parquet(dl.CLEAN_TRENDS)
    print(f"lignes écrites : {relu.count():,}")
    print(f"sans start_ts  : {relu.filter(F.col('start_ts').isNull()).count():,}")
    print(f"pays inconnus  : {relu.filter(F.col('country_name').isNull()).count():,}")
    relu.groupBy("year", "month").count().orderBy("year", "month").show(40)
    spark.stop()


if __name__ == "__main__":
    main()

"""Partie A : brut -> propre. CSV de l'archive (HDFS /raw) -> Parquet partitionné (HDFS /clean).

Ce que fait le job :
  - lecture avec un schéma explicite (l'inférence relirait les 5,5 Go une fois de plus)
  - dates texte -> timestamps UTC
  - normalisation de la tendance (minuscules, sans guillemets autour) pour comparer archive et live
  - country = pays de la location (RU-MOS -> RU, 602 -> US), is_subregion pour ne pas compter deux fois
  - jointure avec la table des locations (noms lisibles)
  - lignes illisibles et lignes sans clé comptées puis écartées, dédoublonnage sur (trends, location, episode_id)
  - écriture Parquet partitionnée par year / month, triée par pays et date
  - rapport qualité et couverture par mois dans /datalake/quality

Lancement (ressources par défaut dans conf/spark-defaults.conf) :
    docker compose exec jupyter spark-submit work/spark_jobs/clean_trends.py
"""
import os
import sys
from datetime import datetime, timezone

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

# Tâches de l'étape de dédoublonnage et d'écriture : ~4x les cœurs du cluster (2 workers x 2),
# et au plus 16 fichiers Parquet par mois.
N_PARTITIONS = 16


def normaliser_tendance(col):
    """'"67"' -> '67', '  Iran War ' -> 'iran war'. Même règle côté streaming."""
    return F.lower(F.trim(F.regexp_replace(col, r'^"+|"+$', "")))


def pays_de(location):
    """Code pays d'une location. Trois formats dans Trends_LocationList.csv :
    'FR' (126 pays), 'RU-MOS' / 'US-CA' (régions : préfixe), '602' (210 métropoles US, codes DMA)."""
    return (F.when(location.rlike("^[0-9]+$"), F.lit("US"))
            .otherwise(F.split(location, "-").getItem(0)))


def lire_brut(spark):
    """CSV brut + colonne _corrupt_record : les lignes illisibles sont gardées pour être comptées."""
    schema = T.StructType(SCHEMA_BRUT.fields + [T.StructField("_corrupt_record", T.StringType())])
    return (spark.read
            .option("header", True)
            .option("enforceSchema", False)   # échoue si l'en-tête ne correspond plus au schéma
            .option("quote", '"')
            .option("escape", '"')            # guillemets doublés : """67"""
            .option("mode", "PERMISSIVE")
            .option("columnNameOfCorruptRecord", "_corrupt_record")
            .schema(schema)
            .csv(dl.RAW_TRENDS))


def stats_brut(brut):
    """Un seul passage sur le CSV : lignes lues, illisibles, sans clé."""
    ligne = brut.agg(
        F.count("*").alias("raw_rows"),
        F.sum(F.col("_corrupt_record").isNotNull().cast("int")).alias("corrupt_rows"),
        F.sum((F.col("_corrupt_record").isNull()
               & (F.col("trends").isNull() | F.col("location").isNull())).cast("int")).alias("missing_key_rows"),
    ).first()
    return {k: int(v or 0) for k, v in ligne.asDict().items()}


def main():
    spark = dl.session("clean_trends")
    spark.conf.set("spark.sql.shuffle.partitions", "64")

    brut = lire_brut(spark)
    stats = stats_brut(brut)
    print(f"CSV lu : {stats}", flush=True)

    locations = (spark.read.option("header", True).csv(dl.RAW_LOCATIONS)
                 .select(F.col("tag").alias("code"), F.col("location").alias("nom")))
    pays = locations.filter(F.col("code").rlike("^[A-Z]{2}$"))

    # Un seul shuffle pour tout le job : la répartition par (year, month, location) sert à la fois au
    # dédoublonnage (ses clés en font partie, Spark ne remélange pas) et à l'écriture. Répartir aussi
    # par location évite que les 4 mois énormes de 2026 (3 à 6 M lignes) tombent chacun sur une seule tâche.
    propre = (brut
              .filter(F.col("_corrupt_record").isNull())
              .filter(F.col("trends").isNotNull() & F.col("location").isNotNull())
              .repartition(N_PARTITIONS, "year", "month", "location")
              .dropDuplicates(["year", "month", "location", "trends", "episode_id"])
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

    # Au plus N_PARTITIONS fichiers par mois, triés par pays puis date : meilleure compression, et les
    # filtres sur country / start_ts sautent des blocs entiers grâce aux statistiques Parquet.
    (propre
     .sortWithinPartitions("year", "month", "country", "start_ts")
     .write.mode("overwrite")
     .option("maxRecordsPerFile", 2_000_000)
     .partitionBy("year", "month")
     .parquet(dl.CLEAN_TRENDS))
    locations.write.mode("overwrite").parquet(dl.CLEAN_LOCATIONS)

    rapport_qualite(spark, stats)
    spark.stop()


def rapport_qualite(spark, stats):
    """Contrôles sur le Parquet écrit (lecture rapide) -> /datalake/quality.

    - clean_trends_report : un JSON de compteurs (lignes rejetées, doublons, valeurs manquantes...)
    - coverage_by_month   : nombre de locations et de pays actifs par mois. La collecte s'est élargie
      en cours de route : comparer des mois entre eux demande de normaliser par ces nombres.
    """
    t = spark.read.parquet(dl.CLEAN_TRENDS)
    controles = t.agg(
        F.count("*").alias("clean_rows"),
        F.sum(F.col("start_ts").isNull().cast("int")).alias("null_start_ts"),
        F.sum((F.col("end_ts") < F.col("start_ts")).cast("int")).alias("end_before_start"),
        F.sum((F.col("duration_hours") < 0).cast("int")).alias("negative_duration"),
        F.sum(F.col("location_name").isNull().cast("int")).alias("unknown_location"),
        F.sum(F.col("country_name").isNull().cast("int")).alias("unknown_country"),
        F.countDistinct("location").alias("distinct_locations"),
        F.countDistinct("country").alias("distinct_countries"),
        F.min("start_ts").cast("string").alias("first_start_ts"),
        F.max("start_ts").cast("string").alias("last_start_ts"),
    ).first().asDict()

    rapport = dict(stats, **controles)
    valides = stats["raw_rows"] - stats["corrupt_rows"] - stats["missing_key_rows"]
    rapport["duplicates_removed"] = valides - rapport["clean_rows"]
    rapport["generated_at"] = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    spark.createDataFrame([rapport]).coalesce(1).write.mode("overwrite").json(dl.quality("clean_trends_report"))

    couverture = (t.groupBy("year", "month")
                  .agg(F.count("*").alias("rows"),
                       F.countDistinct("location").alias("active_locations"),
                       F.countDistinct("country").alias("active_countries"),
                       F.countDistinct(F.when(~F.col("is_subregion"), F.col("location"))).alias("active_country_feeds"))
                  .withColumn("rows_per_location", F.round(F.col("rows") / F.col("active_locations"), 1))
                  .orderBy("year", "month"))
    couverture.coalesce(1).write.mode("overwrite").parquet(dl.quality("coverage_by_month"))

    print("\n=== Rapport qualité (aussi dans /datalake/quality/clean_trends_report) ===")
    for cle, valeur in rapport.items():
        print(f"  {cle:<22} {valeur:,}" if isinstance(valeur, int) else f"  {cle:<22} {valeur}")
    print("\n=== Couverture par mois (/datalake/quality/coverage_by_month) ===")
    couverture.show(40, truncate=False)


if __name__ == "__main__":
    main()

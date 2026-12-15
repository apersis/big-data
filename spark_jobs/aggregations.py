"""Partie C : propre -> gold. Agrégats lus par le dashboard (HDFS /clean -> HDFS /gold).

Chaque table gold est petite (un seul fichier Parquet) : le dashboard la lit en entier via WebHDFS.
Les agrégats comptent par pays (is_subregion = false) pour ne pas compter RU et RU-MOS deux fois.

Lancement :
    docker compose exec jupyter spark-submit --master spark://spark-master:7077 \
        --conf spark.cores.max=3 --executor-memory 3g work/spark_jobs/aggregations.py

TODO (C) : ajouter les agrégats propres à vos questions, chacun dans une fonction gold_<nom>.
"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from pyspark.sql import Window
from pyspark.sql import functions as F

import datalake as dl


def ecrire(df, table):
    df.coalesce(1).write.mode("overwrite").parquet(dl.gold(table))
    print(f"gold/{table} écrit")


def gold_par_pays_mois(t):
    """Volume d'activité : nombre de tendances par pays et par mois."""
    return (t.groupBy("country", "country_name", "year", "month")
            .agg(F.count("*").alias("n_trends"),
                 F.countDistinct("trend").alias("n_distinct_trends"),
                 F.percentile_approx("duration_hours", 0.5).alias("median_duration_h"),
                 F.sum("search_volume_lower").alias("volume_lower_sum")))


def gold_top_mondiaux(t, n=500):
    """Les tendances vues dans le plus de pays : les sujets réellement mondiaux."""
    return (t.groupBy("trend")
            .agg(F.countDistinct("country").alias("n_countries"),
                 F.min("start_ts").alias("first_seen"),
                 F.max("start_ts").alias("last_seen"),
                 F.max("search_volume_lower").alias("max_volume_lower"),
                 F.sum("search_volume_lower").alias("volume_lower_sum"))
            .orderBy(F.desc("n_countries"), F.desc("volume_lower_sum"))
            .limit(n))


def gold_propagation(t, top):
    """Pour chaque tendance mondiale : à quelle heure elle apparaît dans chaque pays,
    et avec combien d'heures de retard sur le premier pays."""
    premiere = (t.join(F.broadcast(top.select("trend")), "trend")
                .groupBy("trend", "country", "country_name")
                .agg(F.min("start_ts").alias("first_seen")))
    w = Window.partitionBy("trend")
    return (premiere
            .withColumn("lag_hours",
                        (F.col("first_seen").cast("long") - F.min(F.col("first_seen").cast("long")).over(w)) / 3600)
            .withColumn("rank", F.rank().over(w.orderBy("first_seen"))))


def gold_heure_jour(t):
    """Heatmap : à quelle heure (UTC) et quel jour démarrent les tendances, par pays."""
    return (t.withColumn("hour_utc", F.hour("start_ts"))
            .groupBy("country", "weekday", "hour_utc")
            .count())


def gold_duree_par_volume(t):
    """Une tendance plus recherchée dure-t-elle plus longtemps ?"""
    return (t.filter(~F.col("duration_is_estimate"))
            .groupBy("search_volume_lower")
            .agg(F.count("*").alias("n"),
                 F.percentile_approx("duration_hours", [0.25, 0.5, 0.75]).alias("duration_h_quartiles"),
                 F.avg("duration_hours").alias("avg_duration_h"))
            .orderBy("search_volume_lower"))


def main():
    spark = dl.session("aggregations")
    spark.conf.set("spark.sql.shuffle.partitions", "64")

    t = (spark.read.parquet(dl.CLEAN_TRENDS)
         .filter(~F.col("is_subregion") & F.col("start_ts").isNotNull())
         .cache())

    ecrire(gold_par_pays_mois(t), "par_pays_mois")
    top = gold_top_mondiaux(t).cache()
    ecrire(top, "top_mondiaux")
    ecrire(gold_propagation(t, top), "propagation")
    ecrire(gold_heure_jour(t), "heure_jour")
    ecrire(gold_duree_par_volume(t), "duree_par_volume")
    spark.stop()


if __name__ == "__main__":
    main()

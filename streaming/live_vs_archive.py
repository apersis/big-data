"""Partie B : « déjà vu dans l'archive ? ». Compare les tendances live aux deux ans d'historique.

Entrées :  /datalake/stream/trends_live   (stream_to_hdfs.py)
           /datalake/clean/trends         (clean_trends.py, partie A)
Sortie :   /datalake/gold/live_vs_archive (petit Parquet, réécrit à chaque lancement)

Une ligne par tendance live et par pays :
    trend, country, live_start, live_volume,
    deja_vu_pays      la tendance était déjà dans l'archive pour ce pays
    episodes_pays     combien de fois, première / dernière apparition (first_seen, last_seen)
    pays_archive      dans combien de pays de l'archive elle est apparue (0 = vraiment nouvelle)

Job batch, à relancer quand on veut rafraîchir :
    docker compose exec jupyter spark-submit --master spark://spark-master:7077 \
        --conf spark.cores.max=2 --executor-memory 2g work/streaming/live_vs_archive.py
"""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "spark_jobs"))

from pyspark.sql import functions as F

import datalake as dl


def main():
    spark = dl.session("live_vs_archive")
    spark.conf.set("spark.sql.shuffle.partitions", "16")

    live = (spark.read.parquet(dl.STREAM_TRENDS)
            .groupBy("trend", "country")
            .agg(F.min("start_ts").alias("live_start"),
                 F.max("search_volume_lower").alias("live_volume")))

    # pays uniquement (is_subregion = false), sinon une tendance compterait une fois par région
    archive = (spark.read.parquet(dl.CLEAN_TRENDS)
               .where(~F.col("is_subregion"))
               .select("trend", "country", "start_ts"))

    # on ne garde de l'archive que les tendances vues en live : la jointure reste petite
    archive = archive.join(F.broadcast(live.select("trend").distinct()), "trend")

    par_pays = (archive.groupBy("trend", "country")
                .agg(F.count("*").alias("episodes_pays"),
                     F.min("start_ts").alias("first_seen"),
                     F.max("start_ts").alias("last_seen")))
    par_tendance = archive.groupBy("trend").agg(F.countDistinct("country").alias("pays_archive"))

    resultat = (live
                .join(par_pays, ["trend", "country"], "left")
                .join(par_tendance, "trend", "left")
                .fillna(0, ["episodes_pays", "pays_archive"])
                .withColumn("deja_vu_pays", F.col("episodes_pays") > 0)
                .orderBy(F.col("live_start").desc()))

    resultat.coalesce(1).write.mode("overwrite").parquet(dl.gold("live_vs_archive"))

    total = resultat.count()
    vus = resultat.where("deja_vu_pays").count()
    print(f"{total} tendances live, dont {vus} déjà présentes dans l'archive pour le même pays")
    resultat.show(20, truncate=40)
    spark.stop()


if __name__ == "__main__":
    main()

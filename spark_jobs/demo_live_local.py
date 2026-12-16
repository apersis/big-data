"""Données live SYNTHÉTIQUES pour tester le dashboard en local, sans Kafka ni producteur RSS.

Écrit, aux formats de la partie B (README, « Contrats entre les parties ») :
    <DATALAKE>/stream/trends_live      une ligne par tendance « reçue »
    <DATALAKE>/stream/trends_windows   fenêtres de 15 min, même calcul que stream_to_hdfs.py, en batch

Les tendances live reprennent des tendances de l'archive locale (pour que live_vs_archive.py trouve
des « déjà vues ») et en ajoutent quelques-unes inventées, préfixées « démo », absentes de l'archive.

Refuse de tourner sur HDFS : ces données ne doivent jamais se mélanger au vrai flux.

    DATALAKE=file://$PWD/data/sample python spark_jobs/demo_live_local.py
    DATALAKE=file://$PWD/data/sample python streaming/live_vs_archive.py
"""
import os
import random
import sys
from datetime import datetime, timedelta, timezone

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from pyspark.sql import functions as F
from pyspark.sql import types as T

import datalake as dl

STREAM_WINDOWS = f"{dl.DATALAKE}/stream/trends_windows"   # même chemin que streaming/stream_to_hdfs.py
PAYS_LIVE = ["FR", "US", "GB", "DE", "BR", "IN", "JP"]
PALIERS = [200, 500, 1000, 2000, 5000, 10000, 20000, 50000]

SCHEMA_LIVE = T.StructType([
    T.StructField("trend", T.StringType()), T.StructField("trend_raw", T.StringType()),
    T.StructField("location", T.StringType()), T.StructField("country", T.StringType()),
    T.StructField("start_ts", T.TimestampType()), T.StructField("search_volume_lower", T.LongType()),
    T.StructField("source", T.StringType()), T.StructField("fetched_ts", T.TimestampType()),
    T.StructField("kafka_ts", T.TimestampType()),
])


def main():
    if not dl.DATALAKE.startswith("file:"):
        sys.exit(f"refusé : DATALAKE={dl.DATALAKE} n'est pas un dossier local (file://...)")
    spark = dl.session("demo_live_local")
    hasard = random.Random(42)
    maintenant = datetime.now(timezone.utc).replace(second=0, microsecond=0)

    # Tendances de l'archive vues dans plusieurs pays : candidates naturelles pour des « déjà vues »
    archive = (spark.read.parquet(dl.CLEAN_TRENDS).where(~F.col("is_subregion"))
               .where(F.col("country").isin(PAYS_LIVE))
               .groupBy("trend").agg(F.collect_set("country").alias("pays"))
               .where(F.size("pays") >= 2).orderBy(F.desc(F.size("pays")), "trend").limit(25).collect())

    lignes = []
    def recue(trend, pays, debut):
        recu = debut + timedelta(minutes=hasard.randint(2, 9))
        lignes.append((trend, trend, pays, pays, debut, hasard.choice(PALIERS), "live", recu, recu))

    for r in archive:                                  # déjà vues : un ou plusieurs pays, parfois un nouveau
        debut = maintenant - timedelta(minutes=hasard.randint(10, 180))
        for pays in hasard.sample(sorted(r["pays"]), k=min(len(r["pays"]), hasard.randint(1, 3))):
            recue(r["trend"], pays, debut + timedelta(minutes=hasard.randint(0, 10)))
        if hasard.random() < 0.3:
            recue(r["trend"], hasard.choice([p for p in PAYS_LIVE if p not in r["pays"]] or PAYS_LIVE), debut)
    for i in range(1, 9):                              # inédites : absentes de l'archive
        debut = maintenant - timedelta(minutes=hasard.randint(10, 180))
        for pays in hasard.sample(PAYS_LIVE, k=hasard.randint(1, 4)):
            recue(f"démo nouveauté {i}", pays, debut + timedelta(minutes=hasard.randint(0, 14)))

    live = spark.createDataFrame(lignes, SCHEMA_LIVE)
    live.coalesce(1).write.mode("overwrite").parquet(dl.STREAM_TRENDS)

    # Même agrégation que requete_fenetres() de stream_to_hdfs.py, en batch
    fenetres = (live.groupBy(F.window("fetched_ts", "15 minutes"), "trend")
                .agg(F.collect_set("location").alias("countries"),
                     F.max("search_volume_lower").alias("max_volume"))
                .select(F.col("window.start").alias("window_start"), F.col("window.end").alias("window_end"),
                        "trend", F.size("countries").alias("n_countries"),
                        F.array_join(F.array_sort("countries"), ",").alias("countries"), "max_volume"))
    fenetres.coalesce(1).write.mode("overwrite").parquet(STREAM_WINDOWS)
    print(f"{live.count()} tendances live synthétiques, {fenetres.count()} lignes de fenêtres -> {dl.DATALAKE}/stream")
    spark.stop()


if __name__ == "__main__":
    main()

"""Partie C : revérifie sur le jeu complet les chiffres mesurés sur l'échantillon de 50 Mo.

Les choix de aggregations.py s'appuient sur des mesures faites sur l'échantillon de développement
(50 premiers Mo du CSV : début de l'alphabet seulement). Ce script les recalcule sur les données du
data lake, en lecture seule (rien n'est écrit). Valeurs de l'échantillon : README, section « Partie C ».

    docker compose exec jupyter spark-submit work/spark_jobs/verif_jeu_complet.py
    (en local : DATALAKE=file://$PWD/data/sample python spark_jobs/verif_jeu_complet.py)
"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from pyspark.sql import Window
from pyspark.sql import functions as F

import aggregations as ag
import datalake as dl

SEUILS_VAGUE_H = [6, 12, 24, 48, 72]


def titre(texte):
    print(f"\n=== {texte}", flush=True)


def main():
    spark = dl.session("verif_jeu_complet")
    spark.conf.set("spark.sql.shuffle.partitions", "64")
    tout = spark.read.parquet(dl.CLEAN_TRENDS)
    t = tout.filter(~F.col("is_subregion") & F.col("start_ts").isNotNull()).cache()

    titre("1. Épisodes « fin avant début » : durée positive (valeur absolue) ? même nuit ?")
    inverses = tout.filter(F.col("end_ts") < F.col("start_ts"))
    ecart_h = (F.col("start_ts").cast("long") - F.col("end_ts").cast("long")) / 3600
    inverses.agg(
        F.count("*").alias("episodes"),
        F.sum((F.col("duration_hours") > 0).cast("int")).alias("duree_positive"),
        F.sum((F.abs(F.col("duration_hours") - ecart_h) < 0.01).cast("int")).alias("duree_egale_valeur_absolue"),
        F.sum((~F.col("duration_is_estimate")).cast("int")).alias("non_estimes"),
    ).show()
    inverses.groupBy(F.to_date("start_ts").alias("jour")).count().orderBy(F.desc("count")).show(10)

    titre("2. weekday = jour de collecte ? (comparé au jour UTC du début)")
    jour_debut = F.date_format("start_ts", "E")
    lendemain = F.date_format(F.col("start_ts") + F.expr("INTERVAL 1 DAY"), "E")
    tout.filter(F.col("weekday").isNotNull()).agg(
        F.round(F.avg((F.col("weekday") != jour_debut).cast("int")) * 100, 1).alias("pct_different_du_debut"),
        F.round(F.avg((F.col("weekday") == lendemain).cast("int")) * 100, 1).alias("pct_lendemain"),
        F.round(F.avg(((F.col("weekday") != jour_debut) & (F.col("weekday") != lendemain)).cast("int")) * 100, 1)
        .alias("pct_ni_meme_jour_ni_lendemain"),
    ).show()

    titre("3. Épisodes non finis (end_ts nul), exclus des durées")
    tout.agg(F.round(F.avg(F.col("end_ts").isNull().cast("int")) * 100, 1).alias("pct_non_finis")).show()

    titre("4. Intensité de collecte : toutes locations (coverage_by_month) contre flux pays")
    indice = ag.gold_indice_collecte(t, spark.read.parquet(dl.quality("coverage_by_month")))
    ref = indice.filter(~F.col("mois_partiel")).agg(F.expr("percentile(rows_per_location, 0.5)")).first()[0]
    (indice.select("year", "month", F.round(F.col("rows_per_location") / ref, 2).alias("indice_global"),
                   F.round("indice_collecte", 2).alias("indice_pays"), "mois_partiel", "collecte_faible")
     .orderBy("year", "month").show(40))

    titre("5. Vagues : sensibilité au seuil (500 tendances du top, classées sur la plus grosse vague)")
    top = ag.gold_top_mondiaux(t, ag.vagues(t)).select("trend").cache()
    for seuil in SEUILS_VAGUE_H:
        v = ag.vagues(t, seuil).join(F.broadcast(top), "trend")
        par_vague = v.select("trend", "wave_id", "wave_n_countries", "wave_span_h").distinct()
        r = par_vague.agg(F.sum((F.col("wave_n_countries") >= ag.MIN_PAYS_VAGUE).cast("int")).alias("n"),
                          F.sum(((F.col("wave_n_countries") >= ag.MIN_PAYS_VAGUE)
                                 & (F.col("wave_span_h") > 24 * 7)).cast("int")).alias("longues")).first()
        q = (v.filter(F.col("wave_n_countries") >= ag.MIN_PAYS_VAGUE)
             .agg(F.expr("percentile(lag_hours, array(0.5, 0.9))")).first()[0])
        print(f"seuil {seuil:>2} h : {r['n']} vagues d'au moins {ag.MIN_PAYS_VAGUE} pays, dont {r['longues']} "
              f"de plus de 7 jours ; retard médian {q[0]:.1f} h, p90 {q[1]:.1f} h", flush=True)

    # Ancien calcul : retard depuis la toute première apparition sur deux ans, mêmes tendances
    premiere = (t.join(F.broadcast(top), "trend").groupBy("trend", "country")
                .agg(F.min("start_ts").cast("long").alias("s")))
    ancien = premiere.withColumn("lag", (F.col("s") - F.min("s").over(Window.partitionBy("trend"))) / 3600)
    q = ancien.agg(F.expr("percentile(lag, array(0.5, 0.9))")).first()[0]
    print(f"ancien calcul (première apparition) : retard médian {q[0]:.1f} h, p90 {q[1]:.1f} h", flush=True)
    spark.stop()


if __name__ == "__main__":
    main()

"""Partie C : propre -> gold. Agrégats lus par le dashboard (HDFS /clean -> HDFS /gold).

Chaque table gold est petite (un seul fichier Parquet) : le dashboard la lit en entier via WebHDFS.
Les agrégats comptent par pays (is_subregion = false) pour ne pas compter RU et RU-MOS deux fois.

Tables écrites :
    par_pays_mois      tendances par pays et par mois, brutes et normalisées par l'intensité de collecte
    indice_collecte    intensité de collecte des flux pays, mois par mois (sert à la normalisation)
    top_mondiaux       tendances qui ont touché le plus de pays en une seule vague
    propagation        par vague : retard d'apparition de chaque pays sur le premier pays de la vague
    heure_jour         heure (UTC) x jour (UTC) x pays x mois de démarrage des tendances
    duree_par_volume   durée des épisodes selon le palier de volume (durées fiables uniquement)

Lancement :
    docker compose exec jupyter spark-submit --master spark://spark-master:7077 \
        --conf spark.cores.max=3 --executor-memory 3g work/spark_jobs/aggregations.py

En local, sur un échantillon (même arborescence que /datalake) :
    DATALAKE=file://$PWD/data/sample python spark_jobs/aggregations.py

Les chiffres cités dans les commentaires ont été mesurés sur l'échantillon de développement
(50 premiers Mo du CSV, 283 594 lignes, triées par tendance : début de l'alphabet seulement), sauf
mention « jeu complet ». À revérifier sur le jeu complet : spark_jobs/verif_jeu_complet.py.
"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from pyspark.sql import Window
from pyspark.sql import functions as F

import datalake as dl

# Propagation : une nouvelle vague commence après ECART_VAGUE_H heures pendant lesquelles la tendance
# n'était active dans aucun pays. Les vagues vues dans moins de MIN_PAYS_VAGUE pays ne sont pas gardées
# (pas de propagation à montrer).
# 24 h, choisi sur l'échantillon de 50 Mo (spark_jobs/verif_jeu_complet.py) : de 6 h à 72 h, le nombre de
# vagues d'au moins 3 pays reste stable (1 061 à 1 105) ; un seuil plus grand fusionne des vagues
# (21 vagues de plus de 7 jours à 24 h, 128 à 72 h). 24 h couvre un cycle jour / nuit entre fuseaux.
ECART_VAGUE_H = 24
MIN_PAYS_VAGUE = 3

# Normalisation : un mois complet dont l'intensité de collecte est sous la moitié de la normale
# (interruption) est signalé ; ses valeurs normalisées sont fragiles (on divise par un petit nombre).
# Les mois partiels (début et fin de la collecte) ont leur propre indicateur, mois_partiel.
SEUIL_COLLECTE_FAIBLE = 0.5


def ecrire(df, table):
    df.coalesce(1).write.mode("overwrite").parquet(dl.gold(table))
    print(f"gold/{table} écrit")


def duree_valide():
    """Durée mesurée et cohérente : fin connue (pas une estimation) et fin >= début.

    Épisodes « fin avant début » : 127 sur le jeu complet (rapport qualité de A), 3 dans l'échantillon
    de 50 Mo. Ces 3 ont une duration_hours POSITIVE (la source a stocké la valeur absolue de l'écart) et
    datent de la nuit du 26/10/2025 (passage à l'heure d'hiver) : un filtre duration_hours >= 0 ne les
    écarterait pas, il faut comparer les timestamps. Non vérifié sur les 127 du jeu complet.
    Écarter les épisodes non finis (31 % de l'échantillon) favorise les épisodes courts : limite connue.
    """
    return (~F.col("duration_is_estimate")
            & F.col("end_ts").isNotNull()
            & (F.col("end_ts") >= F.col("start_ts")))


# --------------------------------------------------------------------------- activité par pays

def gold_indice_collecte(t, couverture):
    """Intensité de collecte des flux pays, mois par mois (1 = régime normal).

    lignes des flux pays du mois / flux pays actifs (active_country_feeds de coverage_by_month),
    rapporté à la médiane des mois complets. La médiane n'est pas tirée par les mois anormaux.

    Pourquoi pas directement coverage_by_month.rows_per_location : elle mélange pays et sous-régions,
    alors que par_pays_mois ne compte que les flux pays. Sur l'échantillon de 50 Mo, le pic de
    juillet-octobre 2026 (indice global 4 à 6,7) vient des sous-régions : l'indice des flux pays reste
    entre 1,0 et 1,25. Diviser par l'indice global y aurait faussement écrasé ces mois.
    """
    lignes_pays = t.groupBy("year", "month").agg(F.count("*").alias("rows_country_feeds"))
    c = (couverture.select("year", "month", "rows_per_location", "active_country_feeds")
         .join(lignes_pays, ["year", "month"])
         .withColumn("rows_per_country_feed", F.col("rows_country_feeds") / F.col("active_country_feeds")))

    # Premier et dernier mois de la collecte : partiels (fin nov. 2024, début nov. 2026)
    mois = F.col("year") * 12 + F.col("month")
    bornes = c.agg(F.min(mois).alias("premier"), F.max(mois).alias("dernier")).first()
    c = c.withColumn("mois_partiel", mois.isin(bornes["premier"], bornes["dernier"]))

    reference = (c.filter(~F.col("mois_partiel"))
                 .agg(F.expr("percentile(rows_per_country_feed, 0.5)")).first()[0])
    return (c.withColumn("indice_collecte", F.col("rows_per_country_feed") / F.lit(reference))
            .withColumn("collecte_faible", ~F.col("mois_partiel")
                        & (F.col("indice_collecte") < SEUIL_COLLECTE_FAIBLE))
            .orderBy("year", "month"))


def gold_par_pays_mois(t, indice):
    """Nombre de tendances par pays et par mois, brut et normalisé.

    n_trends_norm = n_trends / indice_collecte : « combien de tendances ce mois-là si la collecte avait
                    eu son intensité normale ». Suppose les comptes proportionnels à l'intensité de
                    collecte : c'est une approximation, d'où la part en complément.
    part_mois     = part du pays dans les tendances du mois : ne dépend pas de l'intensité de collecte
                    (mais du nombre de pays actifs ce mois-là).
    Mesures non additives (n_distinct_trends, médiane) : à lire mois par mois, jamais à sommer.
    """
    mois = Window.partitionBy("year", "month")
    return (t.groupBy("country", "country_name", "year", "month")
            .agg(F.count("*").alias("n_trends"),
                 F.countDistinct("trend").alias("n_distinct_trends"),
                 F.percentile_approx(F.when(duree_valide(), F.col("duration_hours")), 0.5)
                 .alias("median_duration_h"),
                 F.sum("search_volume_lower").alias("volume_lower_sum"))
            .join(F.broadcast(indice.select("year", "month", "indice_collecte", "mois_partiel",
                                            "collecte_faible")), ["year", "month"], "left")
            .withColumn("n_trends_norm", F.col("n_trends") / F.col("indice_collecte"))
            .withColumn("part_mois", F.col("n_trends") / F.sum("n_trends").over(mois)))


# --------------------------------------------------------------------------- tendances mondiales

def vagues(t, ecart_h=ECART_VAGUE_H):
    """Découpe en vagues les épisodes de CHAQUE tendance, tous pays confondus.
    Une ligne par (tendance, vague, pays) : arrivée du pays dans la vague et retard sur le premier pays.

    Un sujet récurrent (« champions league », « eclipse »...) revient plusieurs fois en deux ans :
    mesurer le retard depuis la toute première apparition mélangerait des événements différents.

    Méthode « gaps and islands », épisodes triés par début :
      - fin effective d'un épisode : end_ts, ou début + durée estimée s'il n'était pas fini ;
      - un épisode ouvre une nouvelle vague s'il démarre plus de ecart_h heures après la fin la plus
        tardive des épisodes précédents (= personne n'en parlait depuis ecart_h heures) ;
      - numéro de vague = somme cumulée de ces débuts de vague.
    Limite : un sujet présent en continu quelque part forme une seule longue vague (wave_span_h).
    """
    fin_estimee = F.timestamp_seconds(F.col("start_ts").cast("long")
                                      + F.coalesce(F.col("duration_hours"), F.lit(0.0)) * 3600)
    episodes = t.select("trend", "country", "country_name", "start_ts",
                        # greatest : une fin avant le début (erreur de la source) compte comme le début
                        F.greatest(F.col("start_ts"), F.coalesce(F.col("end_ts"), fin_estimee)).alias("fin"))

    ordre = Window.partitionBy("trend").orderBy("start_ts", "country")
    fin_avant = F.max("fin").over(ordre.rowsBetween(Window.unboundedPreceding, -1))
    nouvelle = (fin_avant.isNull()
                | (F.col("start_ts") > fin_avant + F.expr(f"INTERVAL {int(ecart_h)} HOURS")))
    episodes = (episodes
                .withColumn("nouvelle_vague", nouvelle.cast("int"))
                .withColumn("wave_id", F.sum("nouvelle_vague")
                            .over(ordre.rowsBetween(Window.unboundedPreceding, Window.currentRow))))

    # Arrivée de chaque pays dans chaque vague (un pays peut avoir plusieurs épisodes dans une vague)
    arrivees = (episodes.groupBy("trend", "wave_id", "country", "country_name")
                .agg(F.min("start_ts").alias("first_seen"), F.max("fin").alias("fin_pays")))

    vague = Window.partitionBy("trend", "wave_id")
    secondes = lambda c: F.col(c).cast("long")
    return (arrivees
            .withColumn("wave_start", F.min("first_seen").over(vague))
            .withColumn("wave_n_countries", F.count("*").over(vague))
            .withColumn("wave_span_h", (F.max(secondes("fin_pays")).over(vague) - secondes("wave_start")) / 3600)
            .withColumn("lag_hours", (secondes("first_seen") - secondes("wave_start")) / 3600)
            .withColumn("rank", F.rank().over(vague.orderBy("first_seen")))
            .drop("fin_pays"))


def gold_top_mondiaux(t, v, n=500):
    """Les sujets réellement mondiaux : ceux qui ont touché le plus de pays EN UNE SEULE VAGUE.

    n_countries (pays distincts sur les deux ans) favorise les sujets récurrents, qui accumulent des
    pays d'une vague à l'autre sans jamais être mondiaux au même moment. Le tri se fait donc sur
    n_countries_max_wave (pays de la plus grosse vague), puis sur n_countries.
    """
    plus_grosse = v.groupBy("trend").agg(F.max("wave_n_countries").alias("n_countries_max_wave"))
    return (t.groupBy("trend")
            .agg(F.countDistinct("country").alias("n_countries"),
                 F.min("start_ts").alias("first_seen"),
                 F.max("start_ts").alias("last_seen"),
                 F.max("search_volume_lower").alias("max_volume_lower"),
                 F.sum("search_volume_lower").alias("volume_lower_sum"))
            .join(plus_grosse, "trend")
            .orderBy(F.desc("n_countries_max_wave"), F.desc("n_countries"), F.desc("volume_lower_sum"))
            .limit(n))


def gold_propagation(v, top, min_pays=MIN_PAYS_VAGUE):
    """Pour chaque tendance du top (donc choisie sur la taille de sa plus grosse vague) et chacune de
    ses vagues d'au moins min_pays pays : retard de chaque pays sur le premier pays DE LA VAGUE."""
    vagues_top = (v.join(F.broadcast(top.select("trend")), "trend")
                  .filter(F.col("wave_n_countries") >= min_pays))
    # Vague principale : celle qui touche le plus de pays (la plus ancienne en cas d'égalité)
    taille = F.struct(F.col("wave_n_countries"), -F.col("wave_id"))
    return (vagues_top
            .withColumn("is_main_wave", taille == F.max(taille).over(Window.partitionBy("trend")))
            .select("trend", "wave_id", "wave_start", "wave_n_countries", "wave_span_h", "is_main_wave",
                    "country", "country_name", "first_seen", "lag_hours", "rank"))


# --------------------------------------------------------------------------- rythmes et durées

def gold_heure_jour(t):
    """Heatmap : à quelle heure et quel jour (UTC tous les deux) démarrent les tendances, par pays et
    par mois (pour le filtre de période du dashboard).

    Le jour est recalculé depuis start_ts : la colonne weekday de la source est le jour de collecte
    (sur l'échantillon de 50 Mo : différente du jour UTC du début dans 57 % des lignes, et alors
    toujours le lendemain). La croiser avec l'heure de début mélangerait deux horloges.
    Table en comptes (additifs) : le dashboard en tire des parts après filtrage pays / période.
    """
    return (t.withColumn("hour_utc", F.hour("start_ts"))
            .withColumn("weekday", F.date_format("start_ts", "E"))
            .groupBy("country", "year", "month", "weekday", "hour_utc")
            .count())


def gold_duree_par_volume(t):
    """Une tendance plus recherchée dure-t-elle plus longtemps ? (durées fiables seulement)"""
    return (t.filter(duree_valide())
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
    couverture = spark.read.parquet(dl.quality("coverage_by_month"))

    indice = gold_indice_collecte(t, couverture).cache()
    ecrire(indice, "indice_collecte")
    ecrire(gold_par_pays_mois(t, indice), "par_pays_mois")
    v = vagues(t).cache()                 # toutes les tendances : sert au top ET à la propagation
    top = gold_top_mondiaux(t, v).cache()
    ecrire(top, "top_mondiaux")
    ecrire(gold_propagation(v, top), "propagation")
    ecrire(gold_heure_jour(t), "heure_jour")
    ecrire(gold_duree_par_volume(t), "duree_par_volume")
    spark.stop()


if __name__ == "__main__":
    main()

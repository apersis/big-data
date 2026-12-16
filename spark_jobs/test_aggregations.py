"""Tests de aggregations.py sur des cas construits à la main, dont on connaît la réponse.

    python spark_jobs/test_aggregations.py          (Spark local, aucune donnée nécessaire)
    docker compose exec jupyter spark-submit --master "local[2]" work/spark_jobs/test_aggregations.py
    (dans le conteneur, python seul ne trouve pas pyspark : passer par spark-submit)

Ne lit ni n'écrit rien dans le data lake : chaque test fabrique un petit DataFrame au schéma de
/datalake/clean/trends (colonnes utiles seulement).
"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

import aggregations as ag

COLONNES = "trend string, country string, country_name string, start string, end string, " \
           "duration_hours double, duration_is_estimate boolean, search_volume_lower long"


def tendances(spark, lignes):
    """lignes : (trend, country, start, end, duration_hours, is_estimate, volume), heures en UTC."""
    df = spark.createDataFrame([(tr, c, c, s, e, d, est, v) for tr, c, s, e, d, est, v in lignes], COLONNES)
    return (df.withColumn("start_ts", F.to_timestamp("start"))
            .withColumn("end_ts", F.to_timestamp("end"))
            .withColumn("year", F.year("start_ts")).withColumn("month", F.month("start_ts"))
            .drop("start", "end"))


def test_propagation(spark):
    """Sujet récurrent : deux vagues à deux mois d'écart, ordre des pays différent."""
    ep = lambda c, s, e: ("eclipse", c, s, e, None, False, 1000)
    t = tendances(spark, [
        # vague 1 : FR puis DE (+2 h) puis US (+10 h)
        ep("FR", "2025-03-01 08:00:00", "2025-03-01 12:00:00"),
        ep("DE", "2025-03-01 10:00:00", "2025-03-01 13:00:00"),
        ep("US", "2025-03-01 18:00:00", "2025-03-01 22:00:00"),
        ep("FR", "2025-03-01 20:00:00", "2025-03-01 21:00:00"),   # 2e épisode FR : même vague, FR compte une fois
        # vague 2, deux mois plus tard : US d'abord, puis JP (+1 h), FR (+5 h)
        ep("US", "2025-05-10 00:00:00", "2025-05-10 03:00:00"),
        ep("JP", "2025-05-10 01:00:00", "2025-05-10 04:00:00"),
        ep("FR", "2025-05-10 05:00:00", "2025-05-10 06:00:00"),
        # « vague » d'un seul pays : écartée (moins de MIN_PAYS_VAGUE pays)
        ep("IT", "2025-08-01 00:00:00", "2025-08-01 02:00:00"),
        # épisode long : FR actif 30 h ; DE démarre 28 h après le début de FR -> même vague,
        # car personne n'a cessé d'en parler (le seuil s'applique depuis la FIN la plus tardive)
        ("marathon", "FR", "2025-04-01 00:00:00", "2025-04-02 06:00:00", None, False, 100),
        ("marathon", "DE", "2025-04-02 04:00:00", "2025-04-02 05:00:00", None, False, 100),
        ("marathon", "ES", "2025-04-02 10:00:00", "2025-04-02 11:00:00", None, False, 100),
        # épisode pas fini (end nul, durée estimée 40 h) : sa fin estimée prolonge la vague
        ("nonfini", "FR", "2025-06-01 00:00:00", None, 40.0, True, 100),
        ("nonfini", "DE", "2025-06-02 12:00:00", "2025-06-02 13:00:00", None, False, 100),
        ("nonfini", "IT", "2025-06-02 14:00:00", "2025-06-02 15:00:00", None, False, 100),
    ])
    top = t.select("trend").distinct()
    p = {(r.trend, r.wave_id, r.country): r for r in ag.gold_propagation(ag.vagues(t), top).collect()}

    assert {(k[1], k[2]): p[k].lag_hours for k in p if k[0] == "eclipse"} == {
        (1, "FR"): 0.0, (1, "DE"): 2.0, (1, "US"): 10.0,
        (2, "US"): 0.0, (2, "JP"): 1.0, (2, "FR"): 5.0}, "retards par vague"
    assert p[("eclipse", 2, "FR")].rank == 3 and p[("eclipse", 1, "FR")].rank == 1
    assert p[("eclipse", 1, "FR")].wave_n_countries == 3
    assert not any(k[0] == "eclipse" and k[1] == 3 for k in p), "vague d'un seul pays écartée"
    assert {k[1] for k in p if k[0] == "marathon"} == {1}, "épisode long : une seule vague"
    assert p[("marathon", 1, "ES")].lag_hours == 34.0
    assert {k[1] for k in p if k[0] == "nonfini"} == {1}, "fin estimée prise en compte"
    principale = {k[1] for k in p if k[0] == "eclipse" and p[k].is_main_wave}
    assert principale == {1}, "égalité de taille : la plus ancienne vague est la principale"
    # l'ancien calcul (première apparition sur 2 ans) aurait donné FR = 0 h et JP = 1 625 h
    print("ok propagation par vague")


def test_top_mondiaux(spark):
    """Sujet récurrent : 6 pays sur deux ans, jamais plus de 2 à la fois. Sujet mondial : 4 pays d'un coup.
    Le tri sur la plus grosse vague doit mettre le sujet mondial devant (l'ancien tri faisait l'inverse)."""
    lignes = []
    for i, (a, b) in enumerate([("FR", "BE"), ("ES", "PT"), ("DE", "AT")]):        # 3 vagues de 2 pays
        for pays in (a, b):
            lignes.append(("derby", pays, f"2025-0{i + 1}-10 12:00:00", f"2025-0{i + 1}-10 14:00:00", 2.0, False, 100))
    for pays in ("US", "JP", "BR", "IN"):                                            # 1 vague de 4 pays
        lignes.append(("eclipse", pays, "2025-04-08 18:00:00", "2025-04-08 20:00:00", 2.0, False, 100))
    t = tendances(spark, lignes)
    top = ag.gold_top_mondiaux(t, ag.vagues(t)).collect()
    assert [r.trend for r in top] == ["eclipse", "derby"], top
    assert (top[0].n_countries_max_wave, top[0].n_countries) == (4, 4)
    assert (top[1].n_countries_max_wave, top[1].n_countries) == (2, 6)
    print("ok top_mondiaux (plus grosse vague)")


def test_sujet_continu(spark):
    """« weather » : actif sans interruption pendant 20 jours dans 5 pays, une seule vague de 480 h.
    Ce n'est pas une propagation : hors du classement et de la propagation, malgré ses 5 pays."""
    lignes = []
    pays = ["FR", "DE", "ES", "IT", "PT"]
    for j in range(40):                                   # 2 épisodes par jour (00-13 h, 12-23 h), 20 jours
        jour = f"2025-03-{1 + j // 2:02d}"
        debut, fin = ("00", "13") if j % 2 == 0 else ("12", "23")
        lignes.append(("weather", pays[j % 5], f"{jour} {debut}:00:00", f"{jour} {fin}:00:00", None, False, 100))
    for p in ("US", "JP", "BR"):                          # événement : 3 pays en 2 h
        lignes.append(("eclipse", p, "2025-04-08 18:00:00", "2025-04-08 20:00:00", 2.0, False, 100))
    t = tendances(spark, lignes)
    v = ag.vagues(t)
    assert v.filter("trend = 'weather'").select("wave_id").distinct().count() == 1, "une seule longue vague"
    assert v.filter("trend = 'weather'").first().wave_span_h > ag.DUREE_MAX_VAGUE_H
    top = ag.gold_top_mondiaux(t, v)
    assert [r.trend for r in top.collect()] == ["eclipse"], "sujet continu hors du classement"
    tous = t.select("trend").distinct()                   # même s'il était passé dans le top
    assert {r.trend for r in ag.gold_propagation(v, tous).collect()} == {"eclipse"}
    print("ok sujet continu écarté")


def test_duree_par_volume(spark):
    t = tendances(spark, [
        ("a", "FR", "2025-01-01 10:00:00", "2025-01-01 12:00:00", 2.0, False, 100),    # gardé
        ("b", "FR", "2025-01-01 10:00:00", "2025-01-01 14:00:00", 4.0, False, 100),    # gardé
        # fin avant début, durée POSITIVE (valeur absolue dans la source) : doit être écarté
        ("c", "FR", "2025-10-26 02:50:00", "2025-10-26 02:30:00", 0.33, False, 100),
        ("d", "FR", "2025-01-01 10:00:00", None, 30.0, True, 100),                     # estimée : écartée
        ("e", "FR", "2025-01-01 10:00:00", "2025-01-01 11:00:00", 1.0, None, 100),     # flag inconnu : écarté
    ])
    r = ag.gold_duree_par_volume(t).collect()
    assert len(r) == 1 and r[0].n == 2 and r[0].avg_duration_h == 3.0, r
    print("ok duree_par_volume")


def test_normalisation(spark):
    """Mois 1 et 5 partiels ; mois 2 normal ; mois 3 collecté 2x plus intensément ; mois 4 interrompu."""
    lignes = []
    def mois(m, fr, de):
        for i in range(fr):
            lignes.append((f"t{i}", "FR", f"2025-0{m}-01 00:00:00", None, None, True, 100))
        for i in range(de):
            lignes.append((f"t{i}", "DE", f"2025-0{m}-01 00:00:00", None, None, True, 100))
    mois(1, 1, 1); mois(2, 6, 4); mois(3, 12, 8); mois(4, 1, 1); mois(5, 1, 1)
    t = tendances(spark, lignes)
    # coverage_by_month de la partie A : active_country_feeds = 2 chaque mois ; rows_per_location
    # (toutes locations) volontairement différent : il ne doit pas servir pour les flux pays
    couverture = spark.createDataFrame(
        [(2025, m, 99.0, 2) for m in (1, 2, 3, 4, 5)],
        "year int, month int, rows_per_location double, active_country_feeds long")
    indice = ag.gold_indice_collecte(t, couverture)
    i = {r.month: r for r in indice.collect()}
    # rows_per_country_feed : 1, 5, 10, 1, 1 -> médiane des mois complets (2, 3, 4) = 5
    assert i[1].mois_partiel and i[5].mois_partiel and not i[2].mois_partiel
    assert abs(i[3].indice_collecte - 2.0) < 1e-9
    p = {(r.country, r.month): r for r in ag.gold_par_pays_mois(t, indice).collect()}
    # FR : 6 puis 12 tendances brutes, mais la même chose une fois la collecte normalisée
    assert abs(p[("FR", 2)].n_trends_norm / p[("FR", 3)].n_trends_norm - 1) < 1e-9
    assert p[("FR", 3)].part_mois == 0.6 and p[("DE", 3)].part_mois == 0.4
    assert i[4].collecte_faible, "mois complet interrompu : signalé"
    assert not i[1].collecte_faible and not i[2].collecte_faible, "mois partiel : pas une interruption"
    print("ok normalisation par_pays_mois")


def test_heure_jour(spark):
    # samedi 1er mars 2025, 23:30 UTC : jour UTC = Sat, même si la source dit Sun (jour de collecte)
    t = tendances(spark, [("x", "FR", "2025-03-01 23:30:00", None, None, True, 100)]).withColumn("weekday", F.lit("Sun"))
    r = ag.gold_heure_jour(t).first()
    assert (r.weekday, r.hour_utc, r.year, r.month) == ("Sat", 23, 2025, 3), r
    print("ok heure_jour")


if __name__ == "__main__":
    spark = (SparkSession.builder.master("local[2]").appName("test_aggregations")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "2")
             .config("spark.ui.enabled", "false")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    test_propagation(spark)
    test_top_mondiaux(spark)
    test_sujet_continu(spark)
    test_duree_par_volume(spark)
    test_normalisation(spark)
    test_heure_jour(spark)
    spark.stop()
    print("tous les tests passent")

"""Partie B : producteur Kafka. Flux RSS « Trending Now » de Google -> topic trends_live.

C'est la même source que l'archive (Trending Now), donc les messages ont les mêmes notions :
tendance, pays, heure de début, palier de volume.

Chaque item du RSS devient un message JSON, clé = code pays :
    {"geo": "FR", "title": "sébastien lecornu", "approx_traffic": 20000,
     "pub_date": "2026-12-15T15:20:00Z", "fetched_at": "2026-12-15T15:24:03Z"}

Le flux renvoie les ~10 dernières tendances : on l'interroge toutes les POLL_SECONDS et on
n'envoie que les items pas encore vus (clé geo + title + pub_date).

Variables : TRENDS_GEOS (FR,US,...), POLL_SECONDS (300), KAFKA_BOOTSTRAP (kafka:9092)
"""
import json
import os
import time
import xml.etree.ElementTree as ET
from collections import OrderedDict
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime

import requests
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

RSS = "https://trends.google.com/trending/rss"
NS = {"ht": "https://trends.google.com/trending/rss"}
TOPIC = "trends_live"

GEOS = [g.strip().upper() for g in os.environ.get("TRENDS_GEOS", "FR,US").split(",") if g.strip()]
POLL_SECONDS = int(os.environ.get("POLL_SECONDS", "300"))
BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")


def iso(dt):
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def lire_flux(geo):
    """Rend la liste des tendances actuelles d'un pays."""
    reponse = requests.get(RSS, params={"geo": geo}, timeout=20,
                           headers={"User-Agent": "Mozilla/5.0 (compatible; trends-student-project)"})
    reponse.raise_for_status()
    racine = ET.fromstring(reponse.content)
    maintenant = iso(datetime.now(timezone.utc))
    tendances = []
    for item in racine.iter("item"):
        trafic = (item.findtext("ht:approx_traffic", default="", namespaces=NS)
                  .replace("+", "").replace(",", "").strip())
        pub = item.findtext("pubDate")
        tendances.append({
            "geo": geo,
            "title": (item.findtext("title") or "").strip(),
            "approx_traffic": int(trafic) if trafic.isdigit() else None,
            "pub_date": iso(parsedate_to_datetime(pub)) if pub else None,
            "fetched_at": maintenant,
        })
    return tendances


def connecter():
    while True:
        try:
            return KafkaProducer(bootstrap_servers=BOOTSTRAP,
                                 key_serializer=lambda k: k.encode("utf-8"),
                                 value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"))
        except NoBrokersAvailable:
            print("Kafka pas prêt, nouvel essai dans 5 s", flush=True)
            time.sleep(5)


def main():
    producteur = connecter()
    deja_vus = OrderedDict()          # mémoire bornée des items envoyés
    print(f"suivi de {', '.join(GEOS)} toutes les {POLL_SECONDS} s -> {TOPIC}", flush=True)
    while True:
        envoyes = 0
        for geo in GEOS:
            try:
                tendances = lire_flux(geo)
            except (requests.RequestException, ET.ParseError) as erreur:
                print(f"{geo} : échec ({erreur})", flush=True)
                continue
            for t in tendances:
                cle = (t["geo"], t["title"], t["pub_date"])
                if not t["title"] or cle in deja_vus:
                    continue
                producteur.send(TOPIC, key=geo, value=t)
                deja_vus[cle] = True
                envoyes += 1
            time.sleep(1)             # politesse envers le serveur entre deux pays
        while len(deja_vus) > 50_000:
            deja_vus.popitem(last=False)
        producteur.flush()
        print(f"[{iso(datetime.now(timezone.utc))}] {envoyes} nouvelle(s) tendance(s) envoyée(s)", flush=True)
        time.sleep(POLL_SECONDS)


if __name__ == "__main__":
    main()

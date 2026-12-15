# Google Trends — architecture Big Data distribuée

Deux ans de tendances de recherche Google (« Trending Now », nov. 2024 → nov. 2026, 1 300+ pays et régions,
~29,8 M lignes, 5,5 Go) analysées avec HDFS + Spark, complétées en temps réel par le flux RSS Trending Now via Kafka.

Source : [aurman/GoogleTrendArchive](https://huggingface.co/datasets/aurman/GoogleTrendArchive) —
Urman, A., Hannák, A., & Baumann, J. (2026). *Google Trend Archive: Global Real-Time Search Trends*.
DOI 10.57967/hf/7531, licence CC-BY-4.0 (usage académique).

## Architecture

```
 Hugging Face ──init.sh──► volume raw_data ──► HDFS /datalake/raw        (fichiers tels quels : CSV, zip)
                                                    │
                                        Spark  clean_trends.py
                                                    ▼
                                             HDFS /datalake/clean        (Parquet, partitionné year/month)
                                                    │
                                        Spark  aggregations.py
                                                    ▼
 RSS Trending Now ──producer──► Kafka ──Spark Streaming──► HDFS /datalake/stream   HDFS /datalake/gold
                               trends_live                        │                      │
                                                                  └──────► Streamlit ◄───┘
```

| Brique | Choix | Pourquoi |
|---|---|---|
| Stockage | HDFS (1 namenode, 1 datanode) | exigé pour les fichiers bruts ; Parquet dessus pour le traitement |
| Format | Parquet partitionné par `year/month` | colonnes typées, compressé, lecture sélective par période |
| Traitement | Spark 3.5 standalone (pas de YARN) | exigé ; standalone suffit sur une machine et consomme moins de RAM |
| Temps réel | Kafka 3.9 (KRaft) + Structured Streaming | exigé ; même source que l'archive → comparaison live / historique |
| Dashboard | Streamlit (provisoire) | Python comme le reste, lecture directe de HDFS via WebHDFS |

## Lancer le projet

Prérequis : Docker Desktop avec **≥ 10 Go de RAM** alloués et **~15 Go de disque** libre.
Arrêter les autres stacks des TP avant (mêmes ports : `docker compose down` dans `kafka-meteo/`).

```bash
docker compose up -d --build              # 1re fois ~5 min de build, puis init télécharge ~6 Go
docker compose logs -f init               # attendre « terminé »

# A : brut -> propre (~10-20 min sur le jeu complet)
docker compose exec jupyter spark-submit --master spark://spark-master:7077 \
    --conf spark.cores.max=3 --executor-memory 3g work/spark_jobs/clean_trends.py

# C : propre -> gold
docker compose exec jupyter spark-submit --master spark://spark-master:7077 \
    --conf spark.cores.max=3 --executor-memory 3g work/spark_jobs/aggregations.py
```

Puis http://localhost:8501. Le producteur et le job streaming tournent dès le `up` : l'onglet « En direct »
se remplit au bout de 1 à 2 minutes.

**Développer sans tout télécharger** : `SAMPLE_MB=200 docker compose up -d --build` ne prend que les 200
premiers Mo du CSV (sous PowerShell : `$env:SAMPLE_MB=200; docker compose up -d --build`).
Attention, le CSV est trié par tendance, pas par date : l'échantillon contient toutes les périodes mais
seulement les tendances du début de l'alphabet.

| Interface | URL |
|---|---|
| HDFS | http://localhost:9870 |
| Spark master | http://localhost:8080 |
| Spark UI (job en cours) | http://localhost:4040 |
| JupyterLab (exploration) | http://localhost:8888 |
| Streamlit | http://localhost:8501 |
| Kafka depuis le PC | localhost:9094 |

## Contrats entre les parties

Définis dans [spark_jobs/datalake.py](spark_jobs/datalake.py) — à modifier ensemble seulement.

**`/datalake/clean/trends`** (Parquet, partitions `year=`, `month=`) — une ligne = un épisode d'une tendance dans une location :

| Colonne | Type | Remarque |
|---|---|---|
| `trend` | string | normalisée : minuscules, sans guillemets autour (clé de comparaison avec le live) |
| `trend_raw` | string | texte d'origine |
| `location`, `location_name` | string | `FR` (pays), `RU-MOS` (région), `602` (métropole US, code DMA) et nom lisible |
| `country`, `country_name` | string | pays de la location : `RU-MOS` → `RU`, `602` → `US` |
| `is_subregion` | bool | **filtrer `false` pour compter par pays** sans doublon |
| `episode_id` | int | n° d'apparition de la tendance dans la location |
| `start_ts`, `end_ts` | timestamp UTC | `end_ts` nul si la tendance n'était pas finie à la collecte |
| `duration_hours`, `duration_is_estimate` | double, bool | |
| `search_volume_lower` | long | **borne basse par paliers** (100, 200, 500, 1000…), pas un volume exact |
| `n_queries`, `related_queries` | int, array | requêtes associées |
| `n_days_observed`, `total_occurrences`, `weekday`, `source` | | `source = "archive"` |

**Topic Kafka `trends_live`** — clé = code pays, valeur JSON :
`{"geo": "FR", "title": "…", "approx_traffic": 20000, "pub_date": "2026-12-15T15:20:00Z", "fetched_at": "…"}`

**`/datalake/stream/trends_live`** (Parquet) — mêmes colonnes communes que l'archive :
`trend, location, country, start_ts, search_volume_lower, source="live"` (+ `trend_raw, fetched_ts, kafka_ts`).

**`/datalake/stream/trends_windows`** (Parquet) — fenêtres de 15 min, une ligne par (fenêtre, tendance) :
`window_start, window_end, trend, n_countries, countries ("FR,US"), max_volume`.
Une fenêtre est écrite une fois terminée : premières lignes ~20-25 min après le démarrage.

**`/datalake/gold/live_vs_archive`** (Parquet, `streaming/live_vs_archive.py`) — « déjà vu dans l'archive ? » :
`trend, country, live_start, live_volume, deja_vu_pays, episodes_pays, first_seen, last_seen, pays_archive`.

### Partie B en pratique

```bash
docker compose logs -f producer stream-job                 # le producteur et le streaming tournent dès le up
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
    --bootstrap-server kafka:9092 --topic trends_live --from-beginning   # voir les messages Kafka

# après la partie A (il faut /datalake/clean/trends) :
docker compose exec jupyter spark-submit --master spark://spark-master:7077 \
    --conf spark.cores.max=2 --executor-memory 2g work/streaming/live_vs_archive.py
```

**`/datalake/gold/<table>`** — un fichier Parquet par table, lu par le dashboard :
`par_pays_mois`, `top_mondiaux`, `propagation`, `heure_jour`, `duree_par_volume`.

## Répartition

| | Fichiers | À faire |
|---|---|---|
| **A — Infra & batch** | `docker-compose.yml`, `docker/`, `ingestion/`, `spark_jobs/clean_trends.py` | tester l'init complet, contrôles qualité (lignes rejetées, dates nulles), régler la mémoire Spark |
| **B — Temps réel** | `streaming/` | requête fenêtrée (top 15 min, tendances multi-pays simultanées), « déjà vu dans l'archive ? » |
| **C — Analyse & dashboard** | `spark_jobs/aggregations.py`, `dashboard/` | choisir les questions, nouveaux agrégats gold, filtres, carte, démo |

## Structure

```
docker-compose.yml   hadoop.env   docker/Dockerfile
ingestion/           init.sh (téléchargement + HDFS), upload_hdfs.py
spark_jobs/          datalake.py (contrat), clean_trends.py (A), aggregations.py (C)
streaming/           producer_trends_rss.py, stream_to_hdfs.py, live_vs_archive.py (B)
dashboard/           app.py (C)
notebooks/           exploration (JupyterLab)
```

## Précautions

- `daily_compressed.zip` contient des fichiers *pickle* : il est stocké tel quel dans HDFS et **n'est jamais
  ouvert** (un pickle peut exécuter du code au chargement).
- Le jeu de données contient trois CSV qui se recoupent ; seul `googletrendarchive_preprocessed_131126.csv`
  (le plus complet) est utilisé, pour éviter les doublons.

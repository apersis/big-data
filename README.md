# Google Trends — architecture Big Data distribuée

Deux ans de tendances de recherche Google (« Trending Now », nov. 2024 → nov. 2026, 1 300+ pays et régions,
29,4 M lignes, 5,5 Go) analysées avec HDFS + Spark, complétées en temps réel par le flux RSS Trending Now via Kafka.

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
| Stockage | HDFS (1 namenode, 1 datanode, réplication 1) | exigé pour les fichiers bruts ; Parquet dessus pour le traitement. Un seul datanode suffit sur une machine : répliquer sur le même disque n'apporte rien |
| Format | Parquet partitionné par `year/month` | colonnes typées, compressé, lecture sélective par période |
| Traitement | Spark 3.5 standalone, 2 workers (pas de YARN) | exigé ; standalone suffit sur une machine et consomme moins de RAM. Deux workers rendent visible la distribution (shuffle, perte d'un worker) |
| Ingestion | `init.sh` dans un conteneur | version du dataset figée (commit Hugging Face), taille + sha256 vérifiés, reprise si le téléchargement coupe, manifeste de provenance dans HDFS |
| Suivi | Spark History Server ; Prometheus + Grafana (optionnel) | rejouer les jobs finis en démo ; voir CPU / RAM / disque par couche pendant un traitement |
| Temps réel | Kafka 3.9 (KRaft) + Structured Streaming | exigé ; même source que l'archive → comparaison live / historique |
| Dashboard | Streamlit (provisoire) | Python comme le reste, lecture directe de HDFS via WebHDFS |

## Lancer le projet

Prérequis : Docker Desktop avec **≥ 10 Go de RAM** alloués et **~15 Go de disque** libre
(6 Go de brut dans le volume `raw_data`, autant dans HDFS, ~1 Go de Parquet propre).
Chaque worker prend 3 cœurs et 3 Go ; avec moins de RAM : `SPARK_WORKER_MEMORY=2g docker compose up -d`.
Arrêter les autres stacks des TP avant (mêmes ports : `docker compose down` dans `kafka-meteo/`).

```bash
docker compose up -d --build              # 1re fois ~5 min de build, puis init télécharge ~6 Go
docker compose logs -f init               # attendre « terminé »

# A : brut -> propre (~8 min sur le jeu complet, ~1 min sur un échantillon de 50 Mo)
docker compose exec jupyter spark-submit work/spark_jobs/clean_trends.py

# C : propre -> gold (~100 s)
docker compose exec jupyter spark-submit work/spark_jobs/aggregations.py

# B : live -> « déjà vu dans l'archive ? » (~35 s, à relancer pour rafraîchir)
docker compose exec jupyter spark-submit work/streaming/live_vs_archive.py
```

Le master, HDFS, le connecteur Kafka et les ressources (4 cœurs, 2 Go par exécuteur) viennent de
[conf/spark-defaults.conf](conf/spark-defaults.conf) : pas besoin de les répéter dans `spark-submit`.

Puis http://localhost:8501. Le producteur et le job streaming tournent dès le `up` : l'onglet « En direct »
se remplit au bout de 1 à 2 minutes, les fenêtres de 15 min au bout de 20 à 25 minutes.

Sous **Git Bash**, préfixer par `MSYS_NO_PATHCONV=1` les commandes qui passent un chemin absolu au
conteneur (`/opt/kafka/...`) : Git Bash le convertit sinon en `C:/Program Files/Git/opt/...`. PowerShell
n'a pas ce problème.

**Développer sans tout télécharger** : `SAMPLE_MB=200 docker compose up -d --build` ne prend que les 200
premiers Mo du CSV (sous PowerShell : `$env:SAMPLE_MB=200; docker compose up -d --build`).
Attention, le CSV est trié par tendance, pas par date : l'échantillon contient toutes les périodes mais
seulement les tendances du début de l'alphabet.

| Interface | URL |
|---|---|
| HDFS | http://localhost:9870 |
| Spark master | http://localhost:8080 |
| Spark UI (job en cours) | http://localhost:4040 |
| Spark History (jobs finis) | http://localhost:18080 |
| JupyterLab (exploration) | http://localhost:8888 |
| Streamlit | http://localhost:8501 |
| Kafka depuis le PC | localhost:9094 |
| Grafana (profil `monitoring`) | http://localhost:3000 (admin / admin) |
| Prometheus (profil `monitoring`) | http://localhost:9090 |

**Monitoring** (optionnel, ~300 Mo de RAM en plus) : `docker compose --profile monitoring up -d`.
Le tableau de bord « Cluster Google Trends » montre les workers vivants, les cœurs et la mémoire Spark
utilisés, ainsi que le CPU, la RAM, le disque et le réseau de chaque couche (HDFS, Spark, Kafka, ingestion,
restitution). cAdvisor ne voit pas les conteneurs avec le stockage containerd de Docker Desktop : un petit
exportateur ([monitoring/docker_exporter.py](monitoring/docker_exporter.py)) lit l'API Docker à la place.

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
docker compose exec jupyter spark-submit work/streaming/live_vs_archive.py
```

**`/datalake/gold/<table>`** — un fichier Parquet par table, lu par le dashboard :
`par_pays_mois`, `indice_collecte`, `top_mondiaux`, `propagation`, `heure_jour`, `duree_par_volume`
(colonnes et choix de calcul : section « Partie C » plus bas).

**`/datalake/raw/google_trends_archive/_manifest.json`** : source, révision, licence, date d'ingestion,
taille et sha256 de chaque fichier.

**`/datalake/quality/`**, écrit par `clean_trends.py` :
- `clean_trends_report` (JSON) : lignes lues, illisibles, sans clé, doublons retirés, dates incohérentes,
  locations inconnues, période couverte ;
- `coverage_by_month` (Parquet) : lignes, locations et pays actifs, lignes par location, pour chaque mois.

## Données : ce que montre le contrôle qualité

Sur le jeu complet : 29 360 665 lignes, aucune illisible, aucun doublon, 127 épisodes dont la fin précède
le début (gardés tels quels, à filtrer pour les calculs de durée), 1 348 locations dans 125 pays, du 28/11/2024 au 13/11/2026.

**La collecte n'est pas homogène dans le temps** : il faut en tenir compte avant de comparer des mois.

| Période | Lignes par location | Cause |
|---|---|---|
| déc. 2024 → juin 2026 | 400 à 630 | régime normal |
| sept. 2025, janv. 2026 | 134, 76 | interruptions de la collecte |
| juil. → oct. 2026 | 2 400 à 5 000 | collecte beaucoup plus fréquente **des sous-régions** (et 1 139 locations seulement en août-sept.) ; les flux pays restent normaux |
| nov. 2024, nov. 2026 | | mois partiels |

Sur le jeu complet, l'intensité de collecte des seuls flux pays (lignes pays / pays actifs, 1 = médiane
des mois complets) reste entre 1,02 et 1,29 de juillet à octobre 2026, contre 4,9 à 10,3 toutes locations
confondues : le pic vient des sous-régions. Elle tombe à 0,29 en sept. 2025 et 0,15 en janv. 2026.
Pour comparer des périodes : rapporter les comptes à l'intensité de collecte du même niveau (pays ou
sous-régions ; `gold/indice_collecte` pour les pays), ou travailler en parts plutôt qu'en volumes bruts.

## Répartition

| | Fichiers | À faire |
|---|---|---|
| **A — Infra & batch** | `docker-compose.yml`, `docker/`, `conf/`, `ingestion/`, `monitoring/`, `spark_jobs/clean_trends.py` | fait (voir ci-dessous) |
| **B — Temps réel** | `streaming/` | fait : fenêtres de 15 min multi-pays, « déjà vu dans l'archive ? » |
| **C — Analyse & dashboard** | `spark_jobs/aggregations.py`, `test_aggregations.py`, `verif_jeu_complet.py`, `dashboard/` | fait : vérifié sur le jeu complet (voir « Partie C ») |
| **Ensemble** | | scénario de démo, justification de la stack à l'oral, répétition sur une machine neuve |

## Structure

```
docker-compose.yml   hadoop.env   docker/Dockerfile
conf/                spark-defaults.conf, log4j2.properties, metrics.properties (partagés par tous les conteneurs Spark)
ingestion/           init.sh (téléchargement + HDFS), upload_hdfs.py
spark_jobs/          datalake.py (contrat), clean_trends.py (A), aggregations.py, test_aggregations.py,
                     verif_jeu_complet.py, demo_live_local.py (C)
streaming/           producer_trends_rss.py, stream_to_hdfs.py, live_vs_archive.py (B)
dashboard/           app.py, pays.py, world-110m.json (fond de carte) (C)
monitoring/          prometheus.yml, docker_exporter.py, grafana/ (provisioning + build_dashboard.py)
notebooks/           exploration (JupyterLab)
```

## Précautions

- `daily_compressed.zip` contient des fichiers *pickle* : il est stocké tel quel dans HDFS et **n'est jamais
  ouvert** (un pickle peut exécuter du code au chargement).
- Le jeu de données contient trois CSV qui se recoupent ; seul `googletrendarchive_preprocessed_131126.csv`
  (le plus complet) est utilisé, pour éviter les doublons.
- Le dataset est figé sur un commit Hugging Face (`REVISION` dans `init.sh`) : un nouvel export de l'auteur ne
  change pas nos chiffres. Les fichiers déjà téléchargés et vérifiés sont réutilisés au prochain `up`.

## Partie A : mesures

Jeu complet, 2 workers × 3 cœurs / 3 Go, sur un PC 12 cœurs / 16 Go :

| Étape | Durée |
|---|---|
| Téléchargement (6,05 Go) | dépend de la connexion ; reprise automatique en cas de coupure |
| Envoi dans HDFS | ~4 min (25 Mo/s) |
| `clean_trends.py` | **455 s** (5,5 Go de CSV → 963 Mo de Parquet, 401 fichiers) |

La première version prenait 1 135 s : deux shuffles (dédoublonnage puis répartition par mois) et, sous
la pression disque, la VM Docker se figeait plus de 60 s. Le master déclarait alors les deux workers morts,
et un étage entier était recalculé. Les deux corrections : un seul shuffle (dédoublonnage et écriture
partitionnés sur `year, month, location`), et des délais de détection allongés (`spark.worker.timeout 180`).
Les deux runs sont consultables dans le History Server.

## Partie C : analyse et dashboard

### Tables gold (`spark_jobs/aggregations.py`)

Toutes au niveau pays (`is_subregion = false`).

| Table | Une ligne = | Colonnes principales |
|---|---|---|
| `par_pays_mois` | pays × mois | `n_trends` (brut), `n_trends_norm`, `part_mois`, `indice_collecte`, `mois_partiel`, `collecte_faible`, `median_duration_h` |
| `indice_collecte` | mois | `rows_per_country_feed`, `indice_collecte` (1 = normal), `rows_per_location` (rappel de `coverage_by_month`) |
| `top_mondiaux` | tendance (500) | `n_countries_max_wave` (pays de la plus grosse vague de 7 jours au plus, clé de tri), `n_countries` (pays cumulés sur 2 ans) |
| `propagation` | tendance × vague × pays | `wave_id`, `wave_start`, `wave_n_countries`, `wave_span_h`, `is_main_wave`, `first_seen`, `lag_hours`, `rank` |
| `heure_jour` | pays × mois × jour × heure (UTC) | `count` (le dashboard en tire des parts) |
| `duree_par_volume` | palier de volume | `n`, quartiles et moyenne de la durée |

### Choix de calcul

Chiffres du **jeu complet** (29,4 M lignes), mesurés par `verif_jeu_complet.py`. Les premiers choix avaient
été faits sur l'échantillon de 50 Mo ; la revérification a confirmé les conclusions sauf pour les vagues,
d'où le plafond de durée ajouté ensuite.

- **Normalisation de `par_pays_mois`** : l'intensité de collecte est mesurée sur les **flux pays**
  (lignes pays du mois / `active_country_feeds` de `coverage_by_month`), rapportée à la médiane des mois complets.
  `rows_per_location` mélange pays et sous-régions : le pic de juillet-octobre 2026 (indice toutes locations
  4,9 à 10,3) vient des sous-régions, l'indice des flux pays reste entre 1,02 et 1,29.
  `n_trends_norm = n_trends / indice_collecte` suppose les comptes proportionnels à l'intensité de collecte
  (approximation) ; `part_mois` ne dépend pas de la collecte. `collecte_faible` signale les mois complets
  interrompus (indice < 0,5) : sept. 2025 (0,29) et janv. 2026 (0,15).
- **Vagues** : les épisodes d'une tendance (tous pays) sont découpés en vagues ; une nouvelle vague commence
  après 24 h sans que la tendance soit active nulle part (fin d'épisode, ou début + durée estimée s'il n'était
  pas fini). Le seuil ne change pas la taille des grands événements (pour le top 500, plus grosse vague
  identique de 6 h à 72 h, ratio médian 1,00), et 24 h est le seul seuil qui n'en abîme aucun : 12 h en coupe
  0,4 % ; 48 h et 72 h fusionnent des vagues qui dépassent alors une semaine (6 % et 12 % du top touchés).
- **Plafond de 7 jours** : une vague plus longue n'est pas un événement qui se propage mais un sujet présent
  en continu. Sans plafond, « weather » (une « vague » de 6 680 h dans 121 pays) et « weather tomorrow »
  ouvraient le classement, et 39 vagues principales du top dépassaient une semaine. Ces vagues sont écartées
  du classement et de la propagation : le top commence par diogo jota (117 pays), new year's eve, chuck norris.
- **Propagation** : retard mesuré depuis le premier pays de la vague ; vagues de moins de 3 pays écartées.
  Sur les vagues gardées, retard médian 4,7 h et p90 48,8 h, contre 219,8 h et 10 679 h avec l'ancien calcul
  (première apparition sur deux ans).
- **`top_mondiaux`** : classé sur le nombre de pays de la plus grosse vague, et c'est ce top qui choisit les
  tendances de `propagation`. Le nombre de pays cumulés sur deux ans favorise les sujets récurrents.
- **Durées** : seulement les épisodes à fin connue et `end_ts >= start_ts`. Les 127 épisodes « fin avant début »
  ont tous une `duration_hours` positive (valeur absolue de l'écart) et datent des deux nuits de passage à
  l'heure d'hiver (76 le 26/10/2025, 51 le 25/10/2026) : un filtre sur la durée ne les écarterait pas.
  Les épisodes non finis (19,7 %) sont exclus : biais vers les épisodes courts.
- **Heure × jour** : le jour est recalculé depuis `start_ts` en UTC. La colonne `weekday` de la source est le
  jour de collecte : elle diffère du jour UTC du début dans 66,6 % des lignes, et c'est alors toujours le
  lendemain.

### Dashboard (`dashboard/app.py`)

Filtres période et pays (barre latérale), cartes par pays (activité, retard de propagation), heatmap
heure × jour en parts (calculées après filtrage : les 168 cases somment à 100 %), onglet « En direct » avec
`live_vs_archive` et `trends_windows`. Le dashboard ne ré-agrège que des sommes ; les médianes et les nombres
de tendances distinctes ne s'additionnent pas d'un mois à l'autre. Le fond de carte (`dashboard/world-110m.json`,
Natural Earth, domaine public) est versionné : la démo marche sans internet.

### Vérifié sur le jeu complet

`aggregations.py` : ~100 s. `verif_jeu_complet.py` (lecture seule, ~2 min 30) imprime les chiffres de la
section « Choix de calcul » : épisodes « fin avant début », `weekday`, épisodes non finis, indices de
collecte mois par mois, effet du seuil et du plafond sur les vagues, top 5 avec et sans plafond.
Tests sur cas construits (`test_aggregations.py`, dont le sujet continu écarté) : voir « Vérifier le projet ».

### Développer en local, sans Docker

La variable `DATALAKE` choisit la source pour tous les scripts : un dossier local de même arborescence
que `/datalake` remplace HDFS. Avec Python 3.11, `pyspark==3.5.0`, Java 17, `pandas`, `pyarrow`,
`streamlit==1.68.0` et `altair` (`hdfs` seulement pour le mode HDFS) :

```bash
export DATALAKE=file://$PWD/data/sample      # data/sample/raw/google_trends_archive/... : échantillon du CSV
python spark_jobs/clean_trends.py            # A, inchangé
python spark_jobs/aggregations.py            # C
python spark_jobs/test_aggregations.py       # cas construits à la main (vagues, top, durées, normalisation, jours)
python spark_jobs/verif_jeu_complet.py       # chiffres de cette section
python spark_jobs/demo_live_local.py         # flux live SYNTHÉTIQUE (refuse de tourner sur HDFS)
python streaming/live_vs_archive.py          # B, inchangé
streamlit run dashboard/app.py
```

## Vérifier le projet

Depuis la racine du dépôt, stack démarrée (`docker compose up -d`). Durées mesurées sur le jeu complet.

| Partie | Commande ou page | Attendu |
|---|---|---|
| Stack | `docker compose ps` | tout « Up », `init` « Exited (0) » |
| A | `docker compose logs init` | se termine par « terminé », fichiers « déjà dans HDFS » au 2e lancement |
| A | http://localhost:9870 → Utilities → Browse, `/datalake` | `raw`, `clean`, `quality`, `gold`, `stream` |
| A | `docker compose exec namenode hdfs fsck /datalake` | `Status: HEALTHY`, 0 bloc sous-répliqué |
| A | `docker compose exec namenode hdfs dfs -cat "/datalake/quality/clean_trends_report/*.json"` | 29 360 665 lignes, 0 illisible, 0 doublon |
| A | `docker compose exec jupyter spark-submit work/spark_jobs/clean_trends.py` | ~8 min ; suivi sur :4040, puis visible sur :18080 |
| A | http://localhost:8080 | 2 workers « ALIVE » |
| B | `docker compose logs -f producer stream-job` | un envoi toutes les 5 min |
| B | `docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic trends_live --from-beginning --max-messages 5` | messages JSON, clé = code pays |
| B | `docker compose exec jupyter spark-submit work/streaming/live_vs_archive.py` | « N tendances live, dont M déjà présentes… » (~2/3) |
| C | `docker compose exec jupyter spark-submit --master "local[2]" work/spark_jobs/test_aggregations.py` | « tous les tests passent » (dans le conteneur, `python` seul ne trouve pas pyspark) |
| C | `docker compose exec jupyter spark-submit work/spark_jobs/aggregations.py` | 6 lignes « gold/… écrit », ~100 s |
| C | `docker compose exec jupyter spark-submit work/spark_jobs/verif_jeu_complet.py` | les chiffres de « Choix de calcul » |
| C | http://localhost:8501 | 6 onglets remplis ; Propagation s'ouvre sur diogo jota (117 pays) |
| Suivi | `docker compose --profile monitoring up -d`, puis http://localhost:3000 | charge par couche pendant un job |

Le jour de la démo : lancer la stack au moins 30 min avant, pour que le flux live et les fenêtres de 15 min
aient des données, puis relancer `live_vs_archive.py` juste avant de montrer l'onglet « En direct ».

#!/usr/bin/env bash
# Récupération des données : Hugging Face -> volume raw_data (/data/raw) -> HDFS /datalake/raw
#
# Les fichiers sont copiés tels que téléchargés, sans transformation (exigence du sujet).
# - version du dataset figée (REVISION) : tout le monde travaille sur les mêmes octets
# - taille et sha256 vérifiés contre les valeurs publiées par Hugging Face
# - idempotent : un fichier vérifié n'est pas retéléchargé, un fichier déjà dans HDFS avec la même
#   taille n'est pas renvoyé ; un téléchargement interrompu reprend où il s'était arrêté
# - un manifeste (_manifest.json) dans HDFS dit d'où vient chaque fichier
#
# Variables :
#   SAMPLE_MB=0          >0 : ne prend que les N premiers Mo du gros CSV (développement sur un portable)
#   DOWNLOAD_ARCHIVE=1   0 : saute daily_compressed.zip (517 Mo)
set -euo pipefail

DATASET="aurman/GoogleTrendArchive"
REVISION="c9bcf14b5d1522456bf3ab3ab40f6a577261d49d"   # commit du 13/11/2026
BASE_URL="https://huggingface.co/datasets/$DATASET/resolve/$REVISION"
LOCAL_DIR="/data/raw"
HDFS_RAW="/datalake/raw/google_trends_archive"
SAMPLE_MB="${SAMPLE_MB:-0}"
DOWNLOAD_ARCHIVE="${DOWNLOAD_ARCHIVE:-1}"
HDFS_PY="python /home/jovyan/work/ingestion/upload_hdfs.py"

# fichier | dossier | taille (octets) | sha256 (publiés par Hugging Face pour cette révision ; vide = pas de sha256)
MAIN_CSV="googletrendarchive_preprocessed_131126.csv"
SOURCES="
Trends_LocationList.csv|locations|28113|
$MAIN_CSV|trends|5536296423|4186579982d8b45826e98586a8ee313f0c9cd64b993de89505ff0d5b046748ef
daily_compressed.zip|archives|516926876|2c62716919db98408ede388ed2c6c59f7db7bd01b197ea019aeded197204e09c
"

log() { echo "[init $(date -u +%H:%M:%S)] $*"; }

# Télécharge et vérifie un fichier. Un fichier .ok à côté mémorise que la vérification est faite.
download() {
  local name="$1" dir="$2" size="$3" sha="$4"
  local dest="$LOCAL_DIR/$dir/$name"
  mkdir -p "$LOCAL_DIR/$dir"
  if [[ -f "$dest" && -f "$dest.ok" ]]; then
    log "déjà téléchargé et vérifié : $name"
    return
  fi
  if [[ ! -f "$dest" ]]; then
    log "téléchargement : $name ($((size / 1000000)) Mo)"
    # Sur plusieurs Go, la connexion finit souvent par être coupée (ex. curl 92 « HTTP/2 stream
    # not closed cleanly »), une erreur que --retry ne couvre pas : on reprend nous-mêmes, à
    # l'octet près (-C -), jusqu'à 20 fois.
    local essai=1
    until curl -L --fail --retry 5 --retry-delay 10 --retry-all-errors -C - -sS \
               -o "$dest.part" "$BASE_URL/$name"; do
      if (( essai >= 20 )); then
        echo "téléchargement de $name abandonné après $essai tentatives (relancer init pour reprendre)" >&2
        exit 1
      fi
      log "coupure ($(stat -c %s "$dest.part" 2>/dev/null || echo 0) octets reçus), reprise dans 10 s (tentative $((++essai)))"
      sleep 10
    done
    mv "$dest.part" "$dest"
  fi
  local got
  got=$(stat -c %s "$dest")
  if [[ "$got" != "$size" ]]; then
    rm -f "$dest"
    echo "taille incorrecte pour $name : $got au lieu de $size (fichier supprimé, relancer init)" >&2
    exit 1
  fi
  if [[ -n "$sha" ]]; then
    log "vérification sha256 : $name"
    if ! echo "$sha  $dest" | sha256sum -c --quiet -; then
      rm -f "$dest"
      echo "sha256 incorrect pour $name (fichier supprimé, relancer init)" >&2
      exit 1
    fi
  fi
  touch "$dest.ok"
}

# 1. Téléchargements
while IFS='|' read -r name dir size sha; do
  [[ -z "$name" ]] && continue
  [[ "$dir" == "archives" && "$DOWNLOAD_ARCHIVE" != "1" ]] && { log "archive sautée (DOWNLOAD_ARCHIVE=0)"; continue; }
  [[ "$name" == "$MAIN_CSV" && "$SAMPLE_MB" -gt 0 ]] && continue
  download "$name" "$dir" "$size" "$sha"
done <<< "$SOURCES"

# 2. Échantillon : les N premiers Mo du gros CSV, dernière ligne (coupée) retirée
if [[ "$SAMPLE_MB" -gt 0 ]]; then
  ACTIVE_CSV="sample_${SAMPLE_MB}mb.csv"
  if [[ ! -f "$LOCAL_DIR/trends/$ACTIVE_CSV" ]]; then
    log "échantillon : $SAMPLE_MB premiers Mo de $MAIN_CSV"
    mkdir -p "$LOCAL_DIR/trends"
    curl -L --fail --retry 5 -sS -r "0-$((SAMPLE_MB * 1024 * 1024 - 1))" "$BASE_URL/$MAIN_CSV" \
      | sed '$d' > "$LOCAL_DIR/trends/$ACTIVE_CSV.part"
    mv "$LOCAL_DIR/trends/$ACTIVE_CSV.part" "$LOCAL_DIR/trends/$ACTIVE_CSV"
  fi
  log "attention : le CSV est trié par tendance (ordre alphabétique), l'échantillon ne contient que le début de l'alphabet"
else
  ACTIVE_CSV="$MAIN_CSV"
fi

# 3. Copie dans HDFS. Dans trends/ il ne doit y avoir qu'un seul CSV (l'échantillon OU le complet),
#    sinon le nettoyage compterait les lignes deux fois.
log "envoi dans HDFS $HDFS_RAW"
$HDFS_PY wait "$HDFS_RAW"
$HDFS_PY put "$LOCAL_DIR/locations/Trends_LocationList.csv" "$HDFS_RAW/locations/Trends_LocationList.csv"
$HDFS_PY put "$LOCAL_DIR/trends/$ACTIVE_CSV" "$HDFS_RAW/trends/$ACTIVE_CSV"
$HDFS_PY keep-only "$HDFS_RAW/trends" "$ACTIVE_CSV"
if [[ "$DOWNLOAD_ARCHIVE" == "1" ]]; then
  $HDFS_PY put "$LOCAL_DIR/archives/daily_compressed.zip" "$HDFS_RAW/archives/daily_compressed.zip"
fi

# 4. Manifeste : provenance de ce qui est dans /raw
$HDFS_PY manifest "$HDFS_RAW" "$DATASET" "$REVISION" "$SAMPLE_MB"

log "terminé. Étape suivante : docker compose exec jupyter spark-submit work/spark_jobs/clean_trends.py"

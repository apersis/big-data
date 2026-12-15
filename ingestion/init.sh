#!/usr/bin/env bash
# Récupération des données : Hugging Face -> volume raw_data (/data/raw) -> HDFS /datalake/raw
#
# Les fichiers sont copiés tels que téléchargés, sans transformation (exigence du sujet).
# Idempotent : un fichier complet n'est pas retéléchargé, un fichier déjà dans HDFS avec la
# même taille n'est pas renvoyé. Un téléchargement interrompu reprend où il s'était arrêté.
#
# Variables :
#   SAMPLE_MB=0          >0 : ne prend que les N premiers Mo du gros CSV (développement sur un portable)
#   DOWNLOAD_ARCHIVE=1   0 : saute daily_compressed.zip (517 Mo)
set -euo pipefail

BASE_URL="https://huggingface.co/datasets/aurman/GoogleTrendArchive/resolve/main"
MAIN_CSV="googletrendarchive_preprocessed_131126.csv"   # version la plus complète (jusqu'au 13/11/2026)
LOCAL_DIR="/data/raw"
HDFS_RAW="/datalake/raw/google_trends_archive"
SAMPLE_MB="${SAMPLE_MB:-0}"
DOWNLOAD_ARCHIVE="${DOWNLOAD_ARCHIVE:-1}"
UPLOAD="python /home/jovyan/work/ingestion/upload_hdfs.py"

log() { echo "[init $(date -u +%H:%M:%S)] $*"; }

# Télécharge $1 dans $2, avec reprise. Le fichier .part n'est renommé qu'une fois complet.
download() {
  local url="$1" dest="$2"
  if [[ -f "$dest" ]]; then
    log "déjà présent : $(basename "$dest")"
    return
  fi
  log "téléchargement : $(basename "$dest")"
  curl -L --fail --retry 5 --retry-delay 10 -C - -o "$dest.part" "$url"
  mv "$dest.part" "$dest"
}

mkdir -p "$LOCAL_DIR/trends" "$LOCAL_DIR/locations" "$LOCAL_DIR/archives"

# 1. Table des locations (code -> nom de pays / région)
download "$BASE_URL/Trends_LocationList.csv" "$LOCAL_DIR/locations/Trends_LocationList.csv"

# 2. Le gros CSV (5,5 Go) ou un échantillon
if [[ "$SAMPLE_MB" -gt 0 ]]; then
  sample="$LOCAL_DIR/trends/sample_${SAMPLE_MB}mb.csv"
  if [[ ! -f "$sample" ]]; then
    log "échantillon : $SAMPLE_MB premiers Mo de $MAIN_CSV"
    curl -L --fail --retry 5 -r "0-$((SAMPLE_MB * 1024 * 1024 - 1))" "$BASE_URL/$MAIN_CSV" \
      | sed '$d' > "$sample.part"   # la dernière ligne est coupée : on la retire
    mv "$sample.part" "$sample"
  fi
  log "attention : le CSV est trié par tendance (ordre alphabétique), l'échantillon ne couvre pas toutes les dates"
else
  download "$BASE_URL/$MAIN_CSV" "$LOCAL_DIR/trends/$MAIN_CSV"
fi

# 3. Archive des fichiers quotidiens bruts (donnée non textuelle, stockée telle quelle, jamais ouverte)
if [[ "$DOWNLOAD_ARCHIVE" == "1" ]]; then
  download "$BASE_URL/daily_compressed.zip" "$LOCAL_DIR/archives/daily_compressed.zip"
fi

# 4. Copie dans HDFS, même arborescence
log "envoi dans HDFS $HDFS_RAW"
$UPLOAD "$LOCAL_DIR" "$HDFS_RAW"

log "terminé. Étape suivante : spark_jobs/clean_trends.py (voir README)"

"""Petites opérations HDFS (via WebHDFS) pour init.sh.

usage :
    python upload_hdfs.py wait      <dossier_hdfs>                 attend que HDFS accepte les écritures
    python upload_hdfs.py put       <fichier_local> <chemin_hdfs>  copie, sautée si même taille dans HDFS
    python upload_hdfs.py keep-only <dossier_hdfs> <nom>...        supprime les autres fichiers du dossier
    python upload_hdfs.py manifest  <dossier_hdfs> <dataset> <revision> <sample_mb>
                                                                   écrit <dossier>/_manifest.json
"""
import json
import os
import sys
import time
from datetime import datetime, timezone

from hdfs import InsecureClient
from hdfs.util import HdfsError

HDFS_WEB = os.environ.get("HDFS_WEB", "http://namenode:9870")
HDFS_USER = os.environ.get("HDFS_USER", "root")


def client():
    return InsecureClient(HDFS_WEB, user=HDFS_USER)


def wait(racine, essais=60):
    c = client()
    for essai in range(1, essais + 1):
        try:
            c.makedirs(racine)
            c.write(f"{racine}/.ping", data=b"ok", overwrite=True)
            c.delete(f"{racine}/.ping")
            return
        except Exception as erreur:  # connexion refusée, safe mode, datanode pas encore inscrit...
            print(f"HDFS pas prêt ({essai}/{essais}) : {str(erreur)[:120]}", flush=True)
            time.sleep(5)
    sys.exit("HDFS injoignable, abandon")


def put(local, distant):
    c = client()
    taille = os.path.getsize(local)
    statut = c.status(distant, strict=False)
    if statut and statut["length"] == taille:
        print(f"déjà dans HDFS : {distant}", flush=True)
        return
    print(f"envoi {os.path.basename(local)} ({taille / 1e6:,.0f} Mo) -> {distant}", flush=True)
    debut = time.time()
    try:
        c.upload(distant, local, overwrite=True, chunk_size=8 * 2**20)
    except HdfsError as erreur:
        sys.exit(f"échec de l'envoi de {local} : {erreur}")
    duree = max(time.time() - debut, 1)
    print(f"  ok en {duree:.0f} s ({taille / 1e6 / duree:.0f} Mo/s)", flush=True)


def keep_only(dossier, *noms):
    c = client()
    for nom in c.list(dossier):
        if nom not in noms:
            print(f"supprimé de HDFS (remplacé) : {dossier}/{nom}", flush=True)
            c.delete(f"{dossier}/{nom}", recursive=True)


def manifest(racine, dataset, revision, sample_mb):
    c = client()
    fichiers = []
    for chemin, _, noms in c.walk(racine):
        for nom in sorted(noms):
            if nom.startswith("_"):
                continue
            statut = c.status(f"{chemin}/{nom}")
            fichiers.append({"path": f"{chemin}/{nom}", "bytes": statut["length"]})
    contenu = {
        "source": f"https://huggingface.co/datasets/{dataset}",
        "revision": revision,
        "license": "CC-BY-4.0",
        "sample_mb": int(sample_mb),
        "ingested_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "files": fichiers,
    }
    c.write(f"{racine}/_manifest.json", data=json.dumps(contenu, indent=2).encode(), overwrite=True)
    total = sum(f["bytes"] for f in fichiers)
    print(f"manifeste écrit : {len(fichiers)} fichier(s), {total / 1e9:.2f} Go dans {racine}", flush=True)


COMMANDES = {"wait": wait, "put": put, "keep-only": keep_only, "manifest": manifest}

if __name__ == "__main__":
    if len(sys.argv) < 3 or sys.argv[1] not in COMMANDES:
        sys.exit(__doc__)
    COMMANDES[sys.argv[1]](*sys.argv[2:])

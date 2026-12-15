"""Copie un dossier local dans HDFS via WebHDFS, en conservant l'arborescence.

Un fichier déjà présent dans HDFS avec la même taille est sauté : le script peut être relancé.
Attend que HDFS accepte les écritures (le namenode reste quelques secondes en safe mode au démarrage).

usage : python upload_hdfs.py <dossier_local> <dossier_hdfs>
"""
import os
import sys
import time

from hdfs import InsecureClient
from hdfs.util import HdfsError

HDFS_WEB = os.environ.get("HDFS_WEB", "http://namenode:9870")
HDFS_USER = os.environ.get("HDFS_USER", "root")


def attendre_hdfs(client, racine, essais=60):
    for essai in range(1, essais + 1):
        try:
            client.makedirs(racine)
            client.write(f"{racine}/.ping", data=b"ok", overwrite=True)
            client.delete(f"{racine}/.ping")
            return
        except Exception as erreur:  # connexion refusée, safe mode, datanode pas encore inscrit...
            print(f"HDFS pas prêt ({essai}/{essais}) : {str(erreur)[:120]}", flush=True)
            time.sleep(5)
    sys.exit("HDFS injoignable, abandon")


def main(local, distant):
    client = InsecureClient(HDFS_WEB, user=HDFS_USER)
    attendre_hdfs(client, distant)

    for dossier, _, fichiers in os.walk(local):
        for nom in sorted(fichiers):
            if nom.endswith(".part"):
                continue
            chemin_local = os.path.join(dossier, nom)
            relatif = os.path.relpath(chemin_local, local).replace(os.sep, "/")
            chemin_hdfs = f"{distant}/{relatif}"
            taille = os.path.getsize(chemin_local)

            statut = client.status(chemin_hdfs, strict=False)
            if statut and statut["length"] == taille:
                print(f"déjà dans HDFS : {chemin_hdfs}", flush=True)
                continue

            print(f"envoi {relatif} ({taille / 1e6:.0f} Mo) -> {chemin_hdfs}", flush=True)
            debut = time.time()
            try:
                client.upload(chemin_hdfs, chemin_local, overwrite=True, chunk_size=8 * 2**20)
            except HdfsError as erreur:
                sys.exit(f"échec de l'envoi de {relatif} : {erreur}")
            print(f"  ok en {time.time() - debut:.0f} s", flush=True)


if __name__ == "__main__":
    if len(sys.argv) != 3:
        sys.exit(__doc__)
    main(sys.argv[1], sys.argv[2].rstrip("/"))

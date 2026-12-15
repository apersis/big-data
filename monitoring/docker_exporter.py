"""Exportateur Prometheus minimal : CPU, mémoire, réseau et disque de chaque conteneur du projet.

Remplace cAdvisor, qui ne reconnaît pas les conteneurs quand Docker Desktop utilise le stockage
containerd (« failed to identify the read-write layer ID »). Ici on interroge l'API Docker
(/var/run/docker.sock), qui marche sous Windows, Mac et Linux et connaît les noms de service compose.

Métriques (label service = nom du service compose) :
    docker_container_cpu_seconds_total        compteur ; rate() = nombre de cœurs utilisés
    docker_container_memory_bytes             mémoire utilisée (hors cache de fichiers)
    docker_container_memory_limit_bytes
    docker_container_network_rx_bytes_total   docker_container_network_tx_bytes_total
    docker_container_disk_read_bytes_total    docker_container_disk_write_bytes_total
"""
import http.client
import json
import os
import socket
import urllib.parse
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

SOCKET = "/var/run/docker.sock"
PORT = int(os.environ.get("EXPORTER_PORT", "9417"))


class UnixConnection(http.client.HTTPConnection):
    def __init__(self):
        super().__init__("localhost", timeout=10)

    def connect(self):
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.settimeout(10)
        self.sock.connect(SOCKET)


def docker(chemin):
    connexion = UnixConnection()
    try:
        connexion.request("GET", chemin)
        reponse = connexion.getresponse()
        return json.loads(reponse.read())
    finally:
        connexion.close()


def projet():
    """Projet compose de ce conteneur : le nom dépend du dossier où chacun a cloné le dépôt."""
    try:
        return docker(f"/containers/{socket.gethostname()}/json")["Config"]["Labels"]["com.docker.compose.project"]
    except (KeyError, OSError):
        return ""


def conteneurs():
    filtre = {"label": [f"com.docker.compose.project={PROJET}" if PROJET else "com.docker.compose.project"]}
    return docker("/containers/json?filters=" + urllib.parse.quote(json.dumps(filtre)))


def mesures(conteneur):
    stats = docker(f"/containers/{conteneur['Id']}/stats?stream=false&one-shot=true")
    memoire = stats.get("memory_stats", {})
    cache = memoire.get("stats", {}).get("inactive_file", 0)   # comme « docker stats »
    reseau = stats.get("networks", {}) or {}
    disque = (stats.get("blkio_stats", {}) or {}).get("io_service_bytes_recursive") or []
    return {
        "docker_container_cpu_seconds_total": stats["cpu_stats"]["cpu_usage"]["total_usage"] / 1e9,
        "docker_container_memory_bytes": max(memoire.get("usage", 0) - cache, 0),
        "docker_container_memory_limit_bytes": memoire.get("limit", 0),
        "docker_container_network_rx_bytes_total": sum(i["rx_bytes"] for i in reseau.values()),
        "docker_container_network_tx_bytes_total": sum(i["tx_bytes"] for i in reseau.values()),
        "docker_container_disk_read_bytes_total": sum(d["value"] for d in disque if d["op"].lower() == "read"),
        "docker_container_disk_write_bytes_total": sum(d["value"] for d in disque if d["op"].lower() == "write"),
    }


def page():
    liste = conteneurs()
    with ThreadPoolExecutor(max_workers=8) as pool:
        resultats = list(pool.map(lambda c: (c, mesures(c)), liste))
    lignes = []
    for c, valeurs in resultats:
        service = c["Labels"].get("com.docker.compose.service", c["Names"][0].lstrip("/"))
        for nom, valeur in valeurs.items():
            lignes.append(f'{nom}{{service="{service}"}} {valeur}')
    return "\n".join(sorted(lignes)) + "\n"


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path.rstrip("/") != "/metrics":
            self.send_error(404)
            return
        try:
            corps, code = page().encode(), 200
        except Exception as erreur:  # socket Docker absent, conteneur disparu pendant la lecture...
            corps, code = f"# erreur : {erreur}\n".encode(), 500
        self.send_response(code)
        self.send_header("Content-Type", "text/plain; version=0.0.4")
        self.end_headers()
        self.wfile.write(corps)

    def log_message(self, *args):
        pass


if __name__ == "__main__":
    PROJET = projet()
    print(f"exportateur Docker sur :{PORT}/metrics (projet compose : {PROJET or 'tous'})", flush=True)
    ThreadingHTTPServer(("0.0.0.0", PORT), Handler).serve_forever()

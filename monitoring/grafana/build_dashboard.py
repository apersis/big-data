"""Génère dashboards/cluster.json (provisionné dans Grafana). Plus lisible et modifiable qu'un JSON écrit à la main.

    python monitoring/grafana/build_dashboard.py
"""
import json
from pathlib import Path

# Une couleur fixe par couche (palette catégorielle validée, pas de recyclage), thème sombre de Grafana
COUCHES = [
    ("HDFS", "namenode|datanode", "#338ced"),
    ("Spark", "spark-master|spark-worker-.*|spark-history|jupyter|stream-job", "#e76624"),
    ("Kafka", "kafka|producer", "#00a888"),
    ("Ingestion", "init", "#d28e05"),
    ("Restitution", "dashboard", "#e24d8b"),
]
WORKERS = [("worker 1", "spark-worker-1:8081", "#338ced"), ("worker 2", "spark-worker-2:8081", "#e76624")]
DS = {"type": "prometheus", "uid": "prometheus"}


def couleur_fixe(nom, hexa):
    return {"matcher": {"id": "byName", "options": nom},
            "properties": [{"id": "color", "value": {"mode": "fixed", "fixedColor": hexa}}]}


def serie_temps(titre, cibles, unite, x, y, w=12, h=8, empile=False, description=""):
    return {
        "type": "timeseries", "title": titre, "description": description, "datasource": DS,
        "gridPos": {"x": x, "y": y, "w": w, "h": h},
        "targets": [{"refId": chr(65 + i), "expr": expr, "legendFormat": nom, "datasource": DS}
                    for i, (nom, expr, _) in enumerate(cibles)],
        "fieldConfig": {
            "defaults": {"unit": unite, "min": 0,
                         "custom": {"lineWidth": 2, "fillOpacity": 25 if empile else 0, "showPoints": "never",
                                    "stacking": {"mode": "normal" if empile else "none"}}},
            "overrides": [couleur_fixe(nom, hexa) for nom, _, hexa in cibles],
        },
        "options": {"legend": {"displayMode": "list", "placement": "bottom"},
                    "tooltip": {"mode": "multi", "sort": "desc"}},
    }


def stat(titre, expr, x, y, w=4, h=4):
    return {"type": "stat", "title": titre, "datasource": DS, "gridPos": {"x": x, "y": y, "w": w, "h": h},
            "targets": [{"refId": "A", "expr": expr, "datasource": DS}],
            "fieldConfig": {"defaults": {"color": {"mode": "fixed", "fixedColor": "text"}}},
            "options": {"colorMode": "none", "graphMode": "none", "reduceOptions": {"calcs": ["lastNotNull"]}}}


def par_couche(metrique, taux=True):
    serie = f"rate({metrique}[1m])" if taux else metrique
    return [(nom, f'sum({serie.replace(metrique, metrique + "{service=~" + chr(34) + regex + chr(34) + "}")})', hexa)
            for nom, regex, hexa in COUCHES]


panneaux = [
    stat("Workers Spark vivants", "metrics_master_aliveWorkers_Value", 0, 0),
    stat("Applications Spark en cours", "metrics_master_apps_Value", 4, 0),
    stat("Cœurs Spark utilisés", "sum(metrics_worker_coresUsed_Value)", 8, 0),
    stat("Cœurs Spark libres", "sum(metrics_worker_coresFree_Value)", 12, 0),
    stat("Mémoire Spark utilisée (Mo)", "sum(metrics_worker_memUsed_MB_Value)", 16, 0),
    stat("Mémoire Spark libre (Mo)", "sum(metrics_worker_memFree_MB_Value)", 20, 0),
    serie_temps("CPU par couche (cœurs)", par_couche("docker_container_cpu_seconds_total"), "none", 0, 4,
                empile=True, description="rate() du temps CPU des conteneurs : 1 = un cœur occupé à 100 %"),
    serie_temps("Mémoire par couche", par_couche("docker_container_memory_bytes", taux=False), "bytes", 12, 4,
                empile=True),
    serie_temps("Écriture disque par couche", par_couche("docker_container_disk_write_bytes_total"), "Bps", 0, 12,
                description="Pendant init : envoi dans HDFS (datanode). Pendant clean_trends : écriture du Parquet."),
    serie_temps("Réseau reçu par couche", par_couche("docker_container_network_rx_bytes_total"), "Bps", 12, 12,
                description="Pendant init : téléchargement depuis Hugging Face."),
    serie_temps("Cœurs Spark utilisés par worker",
                [(nom, f'metrics_worker_coresUsed_Value{{instance="{inst}"}}', hexa) for nom, inst, hexa in WORKERS],
                "none", 0, 20),
    serie_temps("Mémoire Spark réservée par worker (Mo)",
                [(nom, f'metrics_worker_memUsed_MB_Value{{instance="{inst}"}}', hexa) for nom, inst, hexa in WORKERS],
                "none", 12, 20),
]

dashboard = {
    "uid": "google-trends-cluster", "title": "Cluster Google Trends", "editable": True,
    "time": {"from": "now-30m", "to": "now"}, "refresh": "10s", "schemaVersion": 39,
    "panels": [dict(p, id=i + 1) for i, p in enumerate(panneaux)],
}
sortie = Path(__file__).parent / "dashboards" / "cluster.json"
sortie.write_text(json.dumps(dashboard, indent=2, ensure_ascii=False), encoding="utf-8")
print(f"écrit : {sortie}")

"""Partie C : dashboard Streamlit. Lit les tables gold et le flux live dans HDFS (WebHDFS).

    docker compose up -d dashboard   ->   http://localhost:8501

Exemple de départ : un onglet par table gold + un onglet live. À enrichir (filtres pays/période,
carte, recherche d'une tendance...). Si l'outil change plus tard, seule cette partie est à refaire :
les tables gold restent les mêmes.
"""
import io
import os

import altair as alt
import pandas as pd
import streamlit as st
from hdfs import InsecureClient

HDFS_WEB = os.environ.get("HDFS_WEB", "http://namenode:9870")
HDFS_USER = os.environ.get("HDFS_USER", "root")
GOLD = "/datalake/gold"
STREAM = "/datalake/stream/trends_live"
JOURS = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"]

st.set_page_config(page_title="Google Trends — Big Data", layout="wide")

try:
    SOMBRE = st.context.theme.type == "dark"
except Exception:
    SOMBRE = False
SERIE = "#338ced" if SOMBRE else "#257de0"   # une seule série : une seule teinte, pas de légende


# --------------------------------------------------------------------------- lecture HDFS

def client():
    return InsecureClient(HDFS_WEB, user=HDFS_USER)


def lire_parquet(dossier, derniers=None):
    """Lit les fichiers part-*.parquet d'un dossier HDFS (optionnellement les N plus récents)."""
    c = client()
    if not c.status(dossier, strict=False):
        return pd.DataFrame()
    fichiers = [(nom, statut) for nom, statut in c.list(dossier, status=True)
                if nom.startswith("part-") and nom.endswith(".parquet")]
    if derniers:
        fichiers = sorted(fichiers, key=lambda f: f[1]["modificationTime"])[-derniers:]
    morceaux = []
    for nom, _ in fichiers:
        with c.read(f"{dossier}/{nom}") as flux:
            morceaux.append(pd.read_parquet(io.BytesIO(flux.read())))
    return pd.concat(morceaux, ignore_index=True) if morceaux else pd.DataFrame()


@st.cache_data(ttl=600, show_spinner="Lecture des tables gold dans HDFS…")
def gold(table):
    return lire_parquet(f"{GOLD}/{table}")


@st.cache_data(ttl=30, show_spinner="Lecture du flux live…")
def live():
    return lire_parquet(STREAM, derniers=200)


def absente(df, commande):
    if df.empty:
        st.info(f"Table vide ou absente. Lancer : `{commande}`")
        return True
    return False


AGG = "spark_jobs/aggregations.py"

# --------------------------------------------------------------------------- page

st.title("Google Trends — 2 ans de tendances mondiales")
st.caption("Source : Google Trend Archive (Urman, Hannák, Baumann, 2026, CC-BY-4.0) + flux RSS Trending Now en direct")

onglets = st.tabs(["Activité par pays", "Tendances mondiales", "Propagation", "Heure × jour", "Durée", "En direct"])

with onglets[0]:
    df = gold("par_pays_mois")
    if not absente(df, AGG):
        df["mois"] = pd.to_datetime(dict(year=df.year, month=df.month, day=1))
        top = (df.groupby(["country", "country_name"], dropna=False)["n_trends"].sum()
               .sort_values(ascending=False).head(25).reset_index())
        top["pays"] = top["country_name"].fillna(top["country"])
        st.subheader("Pays avec le plus de tendances")
        st.altair_chart(
            alt.Chart(top).mark_bar(color=SERIE, cornerRadiusEnd=4).encode(
                x=alt.X("n_trends:Q", title="Nombre de tendances"),
                y=alt.Y("pays:N", sort="-x", title=None),
                tooltip=["pays", alt.Tooltip("n_trends:Q", format=",")]),
            use_container_width=True)

        choix = st.selectbox("Évolution mensuelle d'un pays", top["pays"])
        code = top.loc[top["pays"] == choix, "country"].iloc[0]
        serie = df[df["country"] == code].sort_values("mois")
        st.altair_chart(
            alt.Chart(serie).mark_line(color=SERIE, strokeWidth=2, point=True).encode(
                x=alt.X("mois:T", title=None),
                y=alt.Y("n_trends:Q", title="Tendances par mois"),
                tooltip=[alt.Tooltip("mois:T", format="%b %Y"), alt.Tooltip("n_trends:Q", format=",")]),
            use_container_width=True)

with onglets[1]:
    df = gold("top_mondiaux")
    if not absente(df, AGG):
        st.subheader("Les sujets vus dans le plus de pays")
        st.altair_chart(
            alt.Chart(df.head(30)).mark_bar(color=SERIE, cornerRadiusEnd=4).encode(
                x=alt.X("n_countries:Q", title="Nombre de pays"),
                y=alt.Y("trend:N", sort="-x", title=None),
                tooltip=["trend", "n_countries", "first_seen", "last_seen",
                         alt.Tooltip("max_volume_lower:Q", format=",", title="volume max (borne basse)")]),
            use_container_width=True)
        with st.expander("Table complète"):
            st.dataframe(df, use_container_width=True)

with onglets[2]:
    df = gold("propagation")
    if not absente(df, AGG):
        tendance = st.selectbox("Tendance", gold("top_mondiaux")["trend"].head(100))
        p = df[df["trend"] == tendance].sort_values("lag_hours")
        p["pays"] = p["country_name"].fillna(p["country"])
        st.subheader(f"« {tendance} » : retard d'apparition par rapport au premier pays")
        st.altair_chart(
            alt.Chart(p.head(40)).mark_bar(color=SERIE, cornerRadiusEnd=4).encode(
                x=alt.X("lag_hours:Q", title="Heures après le premier pays"),
                y=alt.Y("pays:N", sort="x", title=None),
                tooltip=["pays", "first_seen", alt.Tooltip("lag_hours:Q", format=".1f")]),
            use_container_width=True)

with onglets[3]:
    df = gold("heure_jour")
    if not absente(df, AGG):
        pays = st.selectbox("Pays", ["(tous)"] + sorted(df["country"].dropna().unique()))
        h = df if pays == "(tous)" else df[df["country"] == pays]
        h = h.groupby(["weekday", "hour_utc"], as_index=False)["count"].sum()
        st.subheader("Démarrage des tendances (heure UTC)")
        st.altair_chart(
            alt.Chart(h).mark_rect(stroke="white" if not SOMBRE else "#191919", strokeWidth=2).encode(
                x=alt.X("hour_utc:O", title="Heure (UTC)"),
                y=alt.Y("weekday:N", sort=JOURS, title=None),
                color=alt.Color("count:Q", scale=alt.Scale(scheme="blues"), title="Tendances"),
                tooltip=["weekday", "hour_utc", alt.Tooltip("count:Q", format=",")]),
            use_container_width=True)

with onglets[4]:
    df = gold("duree_par_volume")
    if not absente(df, AGG):
        df["mediane_h"] = df["duration_h_quartiles"].map(lambda q: q[1])
        df["palier"] = df["search_volume_lower"].map(lambda v: f"{int(v):,}+")
        st.subheader("Durée médiane d'une tendance selon son palier de volume")
        st.altair_chart(
            alt.Chart(df).mark_bar(color=SERIE, cornerRadiusEnd=4).encode(
                x=alt.X("palier:N", sort=list(df["palier"]), title="Palier de volume de recherche"),
                y=alt.Y("mediane_h:Q", title="Durée médiane (h)"),
                tooltip=["palier", alt.Tooltip("n:Q", format=","), alt.Tooltip("mediane_h:Q", format=".1f")]),
            use_container_width=True)

with onglets[5]:
    df = live()
    if not absente(df, "docker compose up -d producer stream-job   (puis attendre 1 à 2 min)"):
        st.subheader("Dernières tendances reçues via Kafka")
        df = df.sort_values("start_ts", ascending=False)
        mondiaux = set(gold("top_mondiaux").get("trend", pd.Series(dtype=str)))
        df["dans le top mondial de l'archive"] = df["trend"].isin(mondiaux)
        st.metric("Tendances live reçues", f"{len(df):,}")
        st.dataframe(df[["start_ts", "location", "trend_raw", "search_volume_lower",
                         "dans le top mondial de l'archive"]].head(200),
                     use_container_width=True, hide_index=True)
        if st.button("Rafraîchir"):
            live.clear()
            st.rerun()

"""Partie C : dashboard Streamlit. Lit les tables gold et le flux live du data lake.

Source des données : la variable DATALAKE, la même que les jobs Spark (spark_jobs/datalake.py).
  - hdfs://namenode:9000/datalake (défaut, conteneur dashboard) : lecture via WebHDFS (HDFS_WEB)
        docker compose up -d dashboard   ->   http://localhost:8501
  - un dossier local (file:///chemin ou /chemin) de même arborescence (gold/, stream/...) :
        DATALAKE=file://$PWD/data/sample streamlit run dashboard/app.py

Filtres (barre latérale) : période et pays. Ils ne ré-agrègent que des mesures additives (comptes,
sommes) ; une médiane ou un nombre de tendances distinctes ne s'additionne pas d'un mois à l'autre.
Si l'outil change plus tard, seule cette partie est à refaire : les tables gold restent les mêmes.
"""
import glob
import io
import json
import os
from urllib.parse import urlparse

import altair as alt
import pandas as pd
import streamlit as st

from pays import ISO_NUM

DATALAKE = os.environ.get("DATALAKE", "hdfs://namenode:9000/datalake").rstrip("/")
HDFS = DATALAKE.startswith("hdfs://")
RACINE = urlparse(DATALAKE).path if HDFS else DATALAKE.removeprefix("file://")
HDFS_WEB = os.environ.get("HDFS_WEB", "http://namenode:9870")
HDFS_USER = os.environ.get("HDFS_USER", "root")

GOLD = f"{RACINE}/gold"
STREAM = f"{RACINE}/stream/trends_live"
WINDOWS = f"{RACINE}/stream/trends_windows"
JOURS = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"]
AXE_MOIS = alt.X("mois:T", title=None, axis=alt.Axis(format="%m/%Y"))   # deux ans : l'année compte
AGG = "spark_jobs/aggregations.py"
LVA = "streaming/live_vs_archive.py"
MIN_EPISODES = 30            # en dessous, une médiane de durée n'est pas fiable : affichée en clair

with open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "world-110m.json")) as f:
    TOPO = json.load(f)      # fond de carte versionné : la démo marche sans internet

st.set_page_config(page_title="Google Trends — Big Data", layout="wide")

try:
    SOMBRE = st.context.theme.type == "dark"
except Exception:
    SOMBRE = False
SERIE = "#338ced" if SOMBRE else "#257de0"   # une seule série : une seule teinte, pas de légende
# Plusieurs séries : teintes dans un ordre fixe (la couleur suit le pays, pas son rang)
CATEGORIES = (["#338ced", "#e76624", "#00a888", "#d28e05", "#e24d8b"] if SOMBRE
              else ["#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac"])
SEQUENTIEL = ["#0e3d7e", "#9dc8f7"] if SOMBRE else ["#cce3fd", "#0e3d7e"]   # peu -> beaucoup, un bleu
SANS_DONNEE = "#383838" if SOMBRE else "#d9d9d9"   # pays absents : gris neutre, distinct du fond
SURFACE = "#191919" if SOMBRE else "white"


# --------------------------------------------------------------------------- lecture (HDFS ou local)

def client():
    from hdfs import InsecureClient   # importé ici : inutile (et parfois absent) en mode local
    return InsecureClient(HDFS_WEB, user=HDFS_USER)


def fichiers_parquet(dossier):
    """[(chemin, date de modification)] des part-*.parquet d'un dossier ; [] s'il n'existe pas.
    Les autres fichiers (_SUCCESS, _spark_metadata du streaming) sont ignorés."""
    if HDFS:
        c = client()
        if not c.status(dossier, strict=False):
            return []
        return [(f"{dossier}/{nom}", statut["modificationTime"]) for nom, statut in c.list(dossier, status=True)
                if nom.startswith("part-") and nom.endswith(".parquet")]
    return [(chemin, os.path.getmtime(chemin)) for chemin in glob.glob(os.path.join(dossier, "part-*.parquet"))]


def lire_parquet(dossier, derniers=None):
    """Lit les fichiers d'un dossier (optionnellement les N plus récents : le flux grossit sans fin)."""
    fichiers = fichiers_parquet(dossier)
    if derniers:
        fichiers = sorted(fichiers, key=lambda f: f[1])[-derniers:]
    morceaux = []
    for chemin, _ in fichiers:
        if HDFS:
            with client().read(chemin) as flux:
                morceaux.append(pd.read_parquet(io.BytesIO(flux.read())))
        else:
            morceaux.append(pd.read_parquet(chemin))
    return pd.concat(morceaux, ignore_index=True) if morceaux else pd.DataFrame()


@st.cache_data(ttl=600, show_spinner="Lecture des tables gold…")
def gold(table):
    return lire_parquet(f"{GOLD}/{table}")


@st.cache_data(ttl=30, show_spinner="Lecture du flux live…")
def live():
    return lire_parquet(STREAM, derniers=200)


@st.cache_data(ttl=30, show_spinner="Lecture des fenêtres de 15 min…")
def fenetres():
    return lire_parquet(WINDOWS, derniers=200)


@st.cache_data(ttl=30, show_spinner="Lecture de live_vs_archive…")
def live_vs_archive():
    return lire_parquet(f"{GOLD}/live_vs_archive")


def absente(df, commande, colonnes=()):
    if df.empty:
        st.info(f"Table vide ou absente. Lancer : `{commande}`")
        return True
    manquantes = [c for c in colonnes if c not in df.columns]
    if manquantes:
        st.warning(f"Table d'une ancienne version (colonnes manquantes : {', '.join(manquantes)}). "
                   f"Relancer : `{commande}`")
        return True
    return False


def avec_mois(df):
    return df.assign(mois=pd.to_datetime(dict(year=df["year"], month=df["month"], day=1)))


def nom(code):
    return NOMS.get(code, code)


# --------------------------------------------------------------------------- graphiques communs

def carte(df, valeur, titre, format_):
    """Carte du monde : df a une ligne par pays (country, valeur). Les pays sans valeur restent gris."""
    d = df.assign(iso=df["country"].map(ISO_NUM), pays=df["country"].map(nom)).dropna(subset=["iso"])
    d = d[["iso", "pays", valeur]].rename(columns={valeur: "valeur"})
    # Deux couches sur le même fond : tous les pays en gris, puis ceux qui ont une valeur, colorés.
    # (Une seule couche ne marche pas : Vega-Lite supprime les formes dont la couleur vaut null.)
    fond = alt.Data(values=TOPO, format=alt.DataFormat(type="topojson", feature="countries"))
    tous = (alt.Chart().mark_geoshape(fill=SANS_DONNEE, stroke=SURFACE, strokeWidth=0.5)
            .encode(tooltip=[alt.Tooltip("properties.name:N", title="Pays sans données")]))
    avec_valeur = (alt.Chart().mark_geoshape(stroke=SURFACE, strokeWidth=0.5)
                   .transform_lookup(lookup="id", from_=alt.LookupData(d, "iso", ["pays", "valeur"]))
                   .transform_filter("isValid(datum.valeur)")
                   .encode(color=alt.Color("valeur:Q", title=titre, scale=alt.Scale(range=SEQUENTIEL)),
                           tooltip=[alt.Tooltip("pays:N", title="Pays"),
                                    alt.Tooltip("valeur:Q", title=titre, format=format_)]))
    return (alt.layer(tous, avec_valeur, data=fond)
            .transform_filter("datum.id != '010'")          # Antarctique : pas de données, beaucoup de place
            .project("equalEarth")
            .properties(height=430))


def barres(df, x, y, titre_x, tooltip, tri="-x"):
    return (alt.Chart(df).mark_bar(color=SERIE, cornerRadiusEnd=4)
            .encode(x=alt.X(x, title=titre_x), y=alt.Y(y, sort=tri, title=None), tooltip=tooltip))


# --------------------------------------------------------------------------- filtres (barre latérale)

ppm = gold("par_pays_mois")
indice = gold("indice_collecte")
NOMS = ({} if ppm.empty else
        dict(ppm[["country", "country_name"]].drop_duplicates("country")
             .assign(country_name=lambda d: d["country_name"].fillna(d["country"])).values))

st.sidebar.header("Filtres")
mois_dispo = sorted(avec_mois(indice if not indice.empty else ppm)["mois"].unique()) if not ppm.empty else []
if mois_dispo:
    DEBUT, FIN = st.sidebar.select_slider("Période", options=mois_dispo, value=(mois_dispo[0], mois_dispo[-1]),
                                          format_func=lambda m: pd.Timestamp(m).strftime("%m/%Y"))
    DEBUT, FIN = pd.Timestamp(DEBUT), pd.Timestamp(FIN) + pd.offsets.MonthBegin(1)   # FIN exclue
else:
    DEBUT, FIN = pd.Timestamp.min, pd.Timestamp.max
PAYS = st.sidebar.multiselect("Pays (vide = tous)", sorted(NOMS, key=nom),
                              format_func=lambda c: f"{nom(c)} ({c})")
st.sidebar.caption("Les filtres s'appliquent à tous les onglets, sauf mention contraire dans l'onglet.")
st.sidebar.divider()
st.sidebar.caption(f"Données : {'HDFS ' + HDFS_WEB if HDFS else 'dossier local'} `{RACINE}`")


def dans_periode(df, col="mois"):
    return df[(df[col] >= DEBUT) & (df[col] < FIN)]


def dans_pays(df, col="country"):
    return df[df[col].isin(PAYS)] if PAYS else df


# --------------------------------------------------------------------------- page

st.title("Google Trends — 2 ans de tendances mondiales")
st.caption("Source : Google Trend Archive (Urman, Hannák, Baumann, 2026, CC-BY-4.0) + flux RSS Trending Now en direct")

onglets = st.tabs(["Activité par pays", "Tendances mondiales", "Propagation", "Heure × jour", "Durée", "En direct"])

with onglets[0]:
    if not absente(ppm, AGG, ["n_trends_norm", "part_mois", "collecte_faible"]):
        df = dans_periode(avec_mois(ppm))
        mesure = st.radio("Mesure", ["Tendances (collecte normalisée)", "Tendances brutes", "Part du total"],
                          horizontal=True,
                          help="Normalisée : divisée par l'intensité de collecte du mois (1 = régime normal). "
                               "Part : part du pays dans toutes les tendances de la période.")
        faibles = df.loc[df["collecte_faible"], "mois"].drop_duplicates().sort_values()
        if len(faibles):
            st.warning("Collecte interrompue en " + ", ".join(m.strftime("%m/%Y") for m in faibles)
                       + " : les valeurs normalisées de ces mois sont fragiles (division par un petit indice).")
        partiels = df.loc[df["mois_partiel"], "mois"].drop_duplicates().sort_values()
        if len(partiels):
            st.caption("Mois partiels (début / fin de la collecte) : "
                       + ", ".join(m.strftime("%m/%Y") for m in partiels))

        # Agrégats de la période : uniquement des sommes. La part est calculée sur tous les pays,
        # AVANT le filtre pays (sinon elle vaudrait toujours 100 % pour un seul pays).
        periode = df.groupby("country", as_index=False)[["n_trends", "n_trends_norm"]].sum()
        periode["part"] = periode["n_trends"] / periode["n_trends"].sum()
        colonne, fmt = {"Tendances (collecte normalisée)": ("n_trends_norm", ",.0f"),
                        "Tendances brutes": ("n_trends", ",.0f"),
                        "Part du total": ("part", ".2%")}[mesure]
        periode = dans_pays(periode).assign(pays=lambda d: d["country"].map(nom))

        st.subheader("Carte de la période")
        if periode.empty:
            st.info("Aucune tendance pour ces pays dans la période choisie.")
        else:
            st.altair_chart(carte(periode, colonne, mesure, fmt), width="stretch")
            top = periode.sort_values(colonne, ascending=False).head(25)
            st.subheader("Pays les plus actifs")
            st.altair_chart(barres(top, f"{colonne}:Q", "pays:N", mesure,
                                   ["pays:N", alt.Tooltip(f"{colonne}:Q", format=fmt, title=mesure)]),
                            width="stretch")

        st.subheader("Évolution mensuelle")
        if PAYS:
            choisis = PAYS[:len(CATEGORIES)]
            if len(PAYS) > len(CATEGORIES):
                st.caption(f"Courbes limitées aux {len(CATEGORIES)} premiers pays choisis (lisibilité).")
            mensuel = df[df["country"].isin(choisis)].assign(pays=lambda d: d["country"].map(nom))
            col_mois = {"part": "part_mois"}.get(colonne, colonne)
            st.altair_chart(
                alt.Chart(mensuel).mark_line(strokeWidth=2, point=alt.OverlayMarkDef(size=64)).encode(
                    x=AXE_MOIS,
                    y=alt.Y(f"{col_mois}:Q", title=mesure),
                    color=alt.Color("pays:N", title="Pays",
                                    scale=alt.Scale(domain=[nom(c) for c in choisis],
                                                    range=CATEGORIES[:len(choisis)])),
                    tooltip=["pays:N", alt.Tooltip("mois:T", format="%m/%Y"),
                             alt.Tooltip(f"{col_mois}:Q", format=fmt, title=mesure)]),
                width="stretch")
        else:
            # Tous pays : brut et normalisé sur le même axe (même unité) pour voir l'effet de la correction
            total = (df.groupby("mois", as_index=False)[["n_trends", "n_trends_norm"]].sum()
                     .melt("mois", var_name="serie", value_name="tendances")
                     .replace({"serie": {"n_trends": "brutes", "n_trends_norm": "collecte normalisée"}}))
            st.altair_chart(
                alt.Chart(total).mark_line(strokeWidth=2, point=alt.OverlayMarkDef(size=64)).encode(
                    x=AXE_MOIS,
                    y=alt.Y("tendances:Q", title="Tendances par mois, tous pays"),
                    color=alt.Color("serie:N", title=None,
                                    scale=alt.Scale(domain=["brutes", "collecte normalisée"], range=CATEGORIES[:2])),
                    tooltip=["serie:N", alt.Tooltip("mois:T", format="%m/%Y"),
                             alt.Tooltip("tendances:Q", format=",.0f")]),
                width="stretch")
            st.caption("Choisir des pays dans la barre latérale pour comparer leurs courbes.")

        with st.expander("Pourquoi normaliser ? L'intensité de collecte varie d'un mois à l'autre"):
            if not indice.empty:
                ind = avec_mois(indice)
                ref = ind.loc[~ind["mois_partiel"], "rows_per_location"].median()
                ind = ind.assign(globale=ind["rows_per_location"] / ref)
                comp = (ind.melt("mois", ["globale", "indice_collecte"], var_name="serie", value_name="indice")
                        .replace({"serie": {"globale": "toutes locations (coverage_by_month)",
                                            "indice_collecte": "flux pays (utilisé ici)"}}))
                st.markdown(
                    "Lignes collectées par flux et par mois, rapportées à la médiane des mois complets "
                    "(1 = régime normal). Cet onglet ne compte que les flux **pays** : on normalise donc par "
                    "leur indice, pas par l'indice toutes locations de `coverage_by_month`. Quand la courbe "
                    "« toutes locations » monte sans la courbe « flux pays », le surplus vient des "
                    "**sous-régions** et ne concerne pas cet onglet. Un indice sous 0,5 sur un mois complet "
                    "signale une interruption de la collecte.")
                st.altair_chart(
                    alt.Chart(comp).mark_line(strokeWidth=2, point=alt.OverlayMarkDef(size=64)).encode(
                        x=AXE_MOIS,
                        y=alt.Y("indice:Q", title="Intensité de collecte (1 = normal)"),
                        color=alt.Color("serie:N", title=None, scale=alt.Scale(range=CATEGORIES[:2]),
                                        legend=alt.Legend(labelLimit=320)),
                        tooltip=["serie:N", alt.Tooltip("mois:T", format="%m/%Y"),
                                 alt.Tooltip("indice:Q", format=".2f")]),
                    width="stretch")
                st.dataframe(indice, hide_index=True, width="stretch")

with onglets[1]:
    df = gold("top_mondiaux")
    if not absente(df, AGG, ["n_countries_max_wave"]):
        st.subheader("Les sujets qui ont touché le plus de pays en une seule vague")
        st.caption("Classement sur la plus grosse vague, pas sur les pays cumulés en deux ans : un sujet "
                   "récurrent accumule des pays d'une vague à l'autre sans être mondial au même moment. "
                   "Les vagues de plus de 7 jours (sujets présents en continu) ne comptent pas. "
                   "Calculé sur les deux ans et tous les pays : les filtres ne s'appliquent pas à cet onglet.")
        st.altair_chart(
            barres(df.head(30), "n_countries_max_wave:Q", "trend:N", "Pays touchés dans la plus grosse vague",
                   ["trend:N", alt.Tooltip("n_countries_max_wave:Q", title="pays (plus grosse vague)"),
                    alt.Tooltip("n_countries:Q", title="pays cumulés sur 2 ans"), "first_seen:T", "last_seen:T",
                    alt.Tooltip("max_volume_lower:Q", format=",", title="volume max (borne basse)")]),
            width="stretch")
        with st.expander("Table complète"):
            st.dataframe(df, width="stretch", hide_index=True)

with onglets[2]:
    df = gold("propagation")
    if not absente(df, AGG, ["wave_id", "wave_start", "is_main_wave"]):
        st.caption("Une **vague** regroupe les apparitions d'une tendance sans interruption de plus de 24 h "
                   "dans le monde. Le retard est mesuré depuis le premier pays **de la vague** : un sujet "
                   "récurrent a plusieurs vagues. Les vagues de plus de 7 jours (sujets présents en continu, "
                   "comme « weather ») sont écartées. Période : début de vague dans la période choisie.")
        v = dans_periode(df, "wave_start")
        ordre = list(gold("top_mondiaux").get("trend", pd.Series(dtype=str)))
        tendances = sorted(v["trend"].unique(), key=lambda t: ordre.index(t) if t in ordre else len(ordre))
        if not tendances:
            st.info("Aucune vague de tendance mondiale ne commence dans la période choisie.")
        else:
            st.metric("Retard médian d'un pays sur le premier (vagues principales de la période)",
                      f"{v.loc[v['is_main_wave'], 'lag_hours'].median():.1f} h")

            tendance = st.selectbox("Tendance", tendances)
            vagues = (v[v["trend"] == tendance]
                      .drop_duplicates("wave_id")
                      .sort_values("wave_start"))
            libelles = {f"Vague {r.wave_id} — {r.wave_start:%d/%m/%Y} — {r.wave_n_countries} pays"
                        + (" (principale)" if r.is_main_wave else ""): r.wave_id for r in vagues.itertuples()}
            options = list(libelles)
            principale = [i for i, l in enumerate(options) if l.endswith("(principale)")]
            vague = libelles[st.selectbox("Vague", options, index=principale[0] if principale else 0)]
            p = v[(v["trend"] == tendance) & (v["wave_id"] == vague)].sort_values("lag_hours")
            info = p.iloc[0]

            c1, c2, c3 = st.columns(3)
            c1.metric("Pays touchés", int(info["wave_n_countries"]))
            c2.metric("Premier pays", nom(info["country"]))
            c3.metric("Durée de la vague", f"{info['wave_span_h']:.0f} h")

            p = dans_pays(p).assign(pays=lambda d: d["country"].map(nom))
            if PAYS:
                st.caption("Filtre pays actif : seuls les pays choisis sont affichés ; le retard reste mesuré "
                           "depuis le premier pays de la vague, tous pays confondus.")
            st.subheader(f"« {tendance} » : retard d'apparition par pays")
            if p.empty:
                st.info("Aucun des pays choisis n'est touché par cette vague.")
            else:
                st.altair_chart(carte(p, "lag_hours", "Retard (h)", ".1f"), width="stretch")
                st.altair_chart(
                    barres(p.head(40), "lag_hours:Q", "pays:N", "Heures après le premier pays de la vague",
                           ["pays:N", alt.Tooltip("first_seen:T", format="%d/%m/%Y %H:%M", title="apparition (UTC)"),
                            alt.Tooltip("lag_hours:Q", format=".1f", title="retard (h)")], tri="x"),
                    width="stretch")

with onglets[3]:
    df = gold("heure_jour")
    if not absente(df, AGG, ["year", "month"]):
        h = dans_pays(dans_periode(avec_mois(df)))
        h = h.groupby(["weekday", "hour_utc"], as_index=False)["count"].sum()
        # Parts plutôt que comptes : comparer deux pays ou deux périodes de volumes très différents.
        # Calculées APRÈS les filtres, sur des comptes (additifs) : la somme des cases vaut 100 %.
        h["part"] = h["count"] / h["count"].sum()
        st.subheader("Quand démarrent les tendances ? (jour et heure UTC, part des démarrages)")
        if h.empty:
            st.info("Aucune tendance pour ces filtres.")
        else:
            st.altair_chart(
                alt.Chart(h).mark_rect(stroke=SURFACE, strokeWidth=2).encode(
                    x=alt.X("hour_utc:O", title="Heure (UTC)"),
                    y=alt.Y("weekday:N", sort=JOURS, title=None),
                    color=alt.Color("part:Q", scale=alt.Scale(range=SEQUENTIEL), title="Part",
                                    legend=alt.Legend(format=".1%")),
                    tooltip=[alt.Tooltip("weekday:N", title="jour"), alt.Tooltip("hour_utc:O", title="heure UTC"),
                             alt.Tooltip("part:Q", format=".2%", title="part des démarrages"),
                             alt.Tooltip("count:Q", format=",", title="tendances")]),
                width="stretch")
            total = f"{int(h['count'].sum()):,}".replace(",", " ")
            st.caption(f"Chaque case : part des {total} démarrages de la sélection (pays et période filtrés) ; "
                       "les 168 cases somment à 100 %, une répartition uniforme donnerait 0,6 % par case. "
                       "Jour et heure en UTC : pour un seul pays, penser à son fuseau horaire.")

with onglets[4]:
    df = gold("duree_par_volume")
    if not absente(df, AGG):
        q = pd.DataFrame(df["duration_h_quartiles"].tolist(), columns=["q1", "mediane_h", "q3"])
        df = pd.concat([df.drop(columns="duration_h_quartiles"), q], axis=1)
        df["palier"] = df["search_volume_lower"].map(lambda v: f"{int(v):,}+".replace(",", " "))
        df["fiable"] = df["n"] >= MIN_EPISODES
        st.subheader("Durée d'une tendance selon son palier de volume")
        st.caption("Épisodes à durée mesurée seulement (fin connue et postérieure au début), deux ans, tous "
                   f"pays : les filtres ne s'appliquent pas. Barre = médiane, trait = 1er-3e quartile. "
                   f"Paliers de moins de {MIN_EPISODES} épisodes en clair : trop peu de données.")
        base = alt.Chart(df).encode(x=alt.X("palier:N", sort=list(df["palier"]), axis=alt.Axis(labelAngle=0),
                                            title="Palier de volume de recherche (borne basse)"))
        tooltip = ["palier:N", alt.Tooltip("n:Q", format=",", title="épisodes"),
                   alt.Tooltip("q1:Q", format=".1f"), alt.Tooltip("mediane_h:Q", format=".1f", title="médiane (h)"),
                   alt.Tooltip("q3:Q", format=".1f")]
        st.altair_chart(
            base.mark_bar(color=SERIE, cornerRadiusEnd=4).encode(
                y=alt.Y("mediane_h:Q", title="Durée (h)"),
                opacity=alt.condition("datum.fiable", alt.value(1), alt.value(0.35)), tooltip=tooltip)
            + base.mark_rule(strokeWidth=2, color="#9c9c9c" if SOMBRE else "#666666").encode(
                y="q1:Q", y2="q3:Q", tooltip=tooltip),
            width="stretch")
        with st.expander("Table"):
            st.dataframe(df.drop(columns=["fiable"]), hide_index=True, width="stretch")

with onglets[5]:
    df = live()
    if not absente(df, "docker compose up -d producer stream-job   (puis attendre 1 à 2 min)"):
        df = dans_pays(df).sort_values("start_ts", ascending=False)
        st.caption("Le filtre pays s'applique ; la période non (c'est le présent).")
        lva = live_vs_archive()
        if not lva.empty:
            df = df.merge(lva[["trend", "country", "deja_vu_pays", "episodes_pays", "first_seen", "last_seen",
                               "pays_archive"]], on=["trend", "country"], how="left")

        c1, c2, c3 = st.columns(3)
        c1.metric("Tendances live reçues", f"{len(df):,}".replace(",", " "))
        if "deja_vu_pays" in df:
            calcule = df["deja_vu_pays"].notna()
            c2.metric("Déjà vues dans l'archive du même pays",
                      f"{df.loc[calcule, 'deja_vu_pays'].astype(bool).mean():.0%}" if calcule.any() else "—")
            c3.metric("Inconnues de toute l'archive",
                      int((df.loc[calcule, "pays_archive"] == 0).sum()) if calcule.any() else "—")
            if (~calcule).any():
                st.caption(f"{int((~calcule).sum())} tendance(s) arrivée(s) après le dernier calcul de "
                           f"live_vs_archive : relancer `{LVA}`.")
        else:
            st.info(f"Comparaison avec l'archive indisponible. Lancer : `{LVA}`")

        st.subheader("Dernières tendances reçues via Kafka")
        colonnes = {"start_ts": "début (UTC)", "location": "pays", "trend_raw": "tendance",
                    "search_volume_lower": "volume (borne basse)", "deja_vu_pays": "déjà vue dans ce pays",
                    "episodes_pays": "épisodes dans l'archive (pays)", "first_seen": "1re apparition (pays)",
                    "last_seen": "dernière apparition (pays)", "pays_archive": "pays dans l'archive"}
        st.dataframe(df[[c for c in colonnes if c in df]].rename(columns=colonnes).head(200),
                     width="stretch", hide_index=True)

        st.subheader("Sujets simultanés dans plusieurs pays (fenêtres de 15 min)")
        w = fenetres()
        if w.empty:
            st.info("Pas encore de fenêtre : une fenêtre est écrite une fois terminée, "
                    "~20 à 25 min après le démarrage du job streaming.")
        else:
            if PAYS:
                w = w[w["countries"].str.split(",").map(lambda l: bool(set(l) & set(PAYS)))]
            multi = w[w["n_countries"] >= 2].sort_values(["window_start", "n_countries"], ascending=False)
            par_fenetre = (w.assign(multi=w["n_countries"] >= 2)
                           .groupby(["window_start", "window_end"], as_index=False)["multi"]
                           .sum().rename(columns={"multi": "tendances multi-pays"}))
            st.altair_chart(   # chaque barre couvre sa fenêtre de 15 min (début -> fin)
                alt.Chart(par_fenetre)
                .mark_bar(color=SERIE, cornerRadiusTopLeft=4, cornerRadiusTopRight=4, stroke=SURFACE, strokeWidth=2)
                .encode(
                    x=alt.X("window_start:T", title="Fenêtre de 15 min (UTC)", axis=alt.Axis(format="%H:%M")),
                    x2="window_end:T",
                    y2=alt.datum(0),
                    y=alt.Y("tendances multi-pays:Q", title="Tendances dans ≥ 2 pays", axis=alt.Axis(tickMinStep=1)),
                    tooltip=[alt.Tooltip("window_start:T", format="%d/%m %H:%M"), "tendances multi-pays:Q"]),
                width="stretch")
            st.dataframe(multi[["window_start", "window_end", "trend", "n_countries", "countries", "max_volume"]]
                         .head(100), width="stretch", hide_index=True)

        if st.button("Rafraîchir"):
            live.clear()
            fenetres.clear()
            live_vs_archive.clear()
            st.rerun()

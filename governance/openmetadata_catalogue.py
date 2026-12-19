"""
GOUVERNANCE — Catalogue de données dans OpenMetadata (API REST, OpenMetadata 2.x).

Ce que fait le script (idempotent : PUT = créer ou mettre à jour) :
  1. sécurise le compte administrateur (remplace le mot de passe par défaut) ;
  2. crée les services : Kafka, lakehouse Delta, entrepôt PostgreSQL, pipelines NiFi et Airflow ;
  3. enregistre chaque table avec son schéma RÉEL, lu automatiquement :
       - tables Delta : journal de transactions (_delta_log, schemaString) ;
       - tables PostgreSQL : information_schema ;
  4. documente tables et colonnes, applique les tags (couche Bronze/Silver/Gold, sensibilité RGPD),
     rattache l'équipe propriétaire et un glossaire métier ;
  5. trace le lignage de bout en bout : API → NiFi → Kafka → Bronze → Silver → Gold → PostgreSQL.

Exécution : tâche Airflow « catalogue_openmetadata » ou
            docker compose run --rm --no-deps airflow python /opt/project/governance/openmetadata_catalogue.py
"""
import base64
import glob
import json
import os
import sys

import psycopg2
import requests

OM = os.environ.get("OM_HOST", "http://openmetadata:8585") + "/api/v1"
LAKEHOUSE = os.environ.get("LAKEHOUSE", "/data/lakehouse")
ADMIN_EMAIL = "admin@open-metadata.org"
S = requests.Session()
sys.path.insert(0, os.path.dirname(__file__))
from descriptions import COLONNES, GLOSSAIRE, TABLES  # noqa: E402


def api(method, path, ok=(200, 201), **kw):
    r = S.request(method, OM + path, timeout=60, **kw)
    if r.status_code not in ok:
        raise RuntimeError(f"{method} {path} -> {r.status_code} {r.text[:300]}")
    try:
        return r.json() if r.text else {}
    except ValueError:  # certaines réponses (ex. changement de mot de passe) sont du texte brut
        return {"message": r.text}


def b64(s):
    return base64.b64encode(s.encode()).decode()


def connexion():
    nouveau = os.environ.get("OM_ADMIN_PASSWORD")
    for mdp in [m for m in (nouveau, "admin") if m]:
        r = S.post(OM + "/users/login", json={"email": ADMIN_EMAIL, "password": b64(mdp)}, timeout=30)
        if r.ok:
            S.headers["Authorization"] = "Bearer " + r.json()["accessToken"]
            if mdp == "admin" and nouveau:
                api("PUT", "/users/changePassword", json={
                    "username": "admin", "oldPassword": "admin", "newPassword": nouveau,
                    "confirmPassword": nouveau, "requestType": "SELF"})
                print("Mot de passe administrateur par défaut remplacé")
            return
    raise SystemExit("Connexion à OpenMetadata impossible")


# ---------------------------------------------------------------- lecture des schémas réels
DELTA_TYPES = {"long": "BIGINT", "integer": "INT", "double": "DOUBLE", "string": "STRING",
               "timestamp": "TIMESTAMP", "date": "DATE", "boolean": "BOOLEAN", "float": "FLOAT"}
PG_TYPES = {"bigint": "BIGINT", "integer": "INT", "double precision": "DOUBLE", "text": "TEXT",
            "timestamp without time zone": "TIMESTAMP", "timestamp with time zone": "TIMESTAMP",
            "date": "DATE", "boolean": "BOOLEAN", "real": "FLOAT", "numeric": "NUMERIC"}


def schema_delta(chemin):
    """Dernier schéma enregistré dans le journal de transactions Delta."""
    schema = None
    for f in sorted(glob.glob(f"{chemin}/_delta_log/*.json")):
        for ligne in open(f, encoding="utf-8"):
            action = json.loads(ligne)
            if "metaData" in action:
                schema = json.loads(action["metaData"]["schemaString"])
    if not schema:
        return []
    return [(c["name"], DELTA_TYPES.get(c["type"] if isinstance(c["type"], str) else "", "STRING"))
            for c in schema["fields"]]


def tables_postgres():
    conn = psycopg2.connect(host=os.environ.get("DWH_HOST", "postgres"), dbname="dwh",
                            user=os.environ["DWH_USER"], password=os.environ["DWH_PASSWORD"])
    with conn, conn.cursor() as cur:
        cur.execute("""SELECT table_schema, table_name, column_name, data_type FROM information_schema.columns
                       WHERE table_schema IN ('gold','rt','monitoring') ORDER BY 1, 2, ordinal_position""")
        res = {}
        for sch, tab, col, typ in cur.fetchall():
            res.setdefault((sch, tab), []).append((col, PG_TYPES.get(typ, "STRING")))
    return res


# ---------------------------------------------------------------- création des entités
def tag(fqn):
    return {"tagFQN": fqn, "source": "Classification", "labelType": "Manual", "state": "Confirmed"}


def classifications():
    for nom, desc, tags in [
        ("Couche", "Couche du lakehouse (architecture médaillon)",
         {"Bronze": "Données brutes, telles que reçues de la source",
          "Silver": "Données nettoyées, typées, dédoublonnées et contrôlées (Great Expectations)",
          "Gold": "Données agrégées prêtes pour l'analyse, le cube et le machine learning",
          "Service": "Tables publiées pour la restitution (Superset, Grafana)"}),
        ("RGPD", "Sensibilité des données au sens du RGPD",
         {"DonneePublique": "Donnée publique en open data (Licence Ouverte Etalab 2.0), aucune donnée personnelle",
          "DonneeTechnique": "Donnée technique de fonctionnement de la plateforme (journaux, métriques)",
          "DonneePersonnelle": "Donnée à caractère personnel — accès restreint (aucune dans ce projet)"}),
    ]:
        api("PUT", "/classifications", json={"name": nom, "description": desc})
        for t, d in tags.items():
            api("PUT", "/tags", json={"name": t, "classification": nom, "description": d})


def equipe():
    return api("PUT", "/teams", json={"name": "equipe_observatoire", "displayName": "Équipe Observatoire",
                                      "teamType": "Group",
                                      "description": "Trinôme du projet Observatoire des prix des carburants"})["id"]


def service(type_service, body):
    return api("PUT", f"/services/{type_service}", json=body)["fullyQualifiedName"]


def table(service_fqn, base, schema, nom, colonnes, couche, equipe_id, rgpd="RGPD.DonneePublique"):
    db = api("PUT", "/databases", json={"name": base, "service": service_fqn})["fullyQualifiedName"]
    sch = api("PUT", "/databaseSchemas", json={"name": schema, "database": db})["fullyQualifiedName"]
    cols = [{"name": c, "dataType": t, "dataTypeDisplay": t.lower(),
             "description": COLONNES.get(c, ""), "tags": []} for c, t in colonnes]
    t = api("PUT", "/tables", json={
        "name": nom, "databaseSchema": sch, "columns": cols, "tableType": "Regular",
        "description": TABLES.get(nom, TABLES.get(f"{schema}.{nom}", "")),
        "tags": [tag(couche), tag(rgpd)], "owners": [{"id": equipe_id, "type": "team"}]})
    return t["id"]


def lignage(src, dst, src_type="table", dst_type="table", desc="", pipeline=None):
    details = {"description": desc}
    if pipeline:
        details["pipeline"] = {"id": pipeline, "type": "pipeline"}
    api("PUT", "/lineage", json={"edge": {"fromEntity": {"id": src, "type": src_type},
                                          "toEntity": {"id": dst, "type": dst_type}, "lineageDetails": details}})


def glossaire(equipe_id):
    api("PUT", "/glossaries", json={"name": "Observatoire", "displayName": "Glossaire Observatoire carburants",
                                    "description": "Vocabulaire métier de l'observatoire des prix des carburants",
                                    "owners": [{"id": equipe_id, "type": "team"}]})
    for nom, desc in GLOSSAIRE.items():
        api("PUT", "/glossaryTerms", json={"glossary": "Observatoire", "name": nom, "description": desc})


def main():
    connexion()
    print("Connecté à OpenMetadata", api("GET", "/system/version").get("version"))
    classifications()
    eq = equipe()
    glossaire(eq)

    # --- services
    kafka = service("messagingServices", {"name": "kafka_observatoire", "serviceType": "Kafka",
                                          "description": "Bus de messages du chemin temps réel",
                                          "connection": {"config": {"type": "Kafka", "bootstrapServers": "kafka:9092"}}})
    lake = service("databaseServices", {"name": "lakehouse_delta", "serviceType": "CustomDatabase",
                                        "description": "Lakehouse Delta Lake (Bronze / Silver / Gold) — volume /data/lakehouse",
                                        "connection": {"config": {"type": "CustomDatabase",
                                                                  "sourcePythonClass": "delta_lake.local"}}})
    dwh = service("databaseServices", {"name": "dwh_postgres", "serviceType": "Postgres",
                                       "description": "Entrepôt de service lu par Superset et Grafana",
                                       "connection": {"config": {"type": "Postgres", "hostPort": "postgres:5432",
                                                                 "username": "dwh_reader", "database": "dwh",
                                                                 "authType": {"password": os.environ.get("DWH_READER_PASSWORD", "")}}}})
    pipes = {}
    for nom, typ, url, desc, taches in [
        ("nifi_observatoire", "Nifi", "http://nifi:8080", "Ingestion NiFi",
         [("temps_reel", "API → Kafka toutes les 10 min"), ("historique", "Archives annuelles → landing")]),
        ("airflow_observatoire", "Airflow", "http://airflow:8080", "Orchestration Airflow",
         [("bronze", "XML → Bronze"), ("silver_qualite", "Nettoyage + Great Expectations"),
          ("gold_cube", "Étoile + cube Spark SQL"), ("features_ml", "Variables ML"),
          ("ml_entrainement", "Spark MLlib + MLflow"), ("ml_prediction", "Prédictions 24 h")]),
    ]:
        conn = ({"type": "Nifi", "hostPort": url, "nifiConfig": {"username": "-", "password": "-",
                                                                 "verifySSL": False}} if typ == "Nifi" else
                {"type": "Airflow", "hostPort": url, "connection": {"type": "Backend"}})
        try:
            fqn = service("pipelineServices", {"name": nom, "serviceType": typ, "description": desc,
                                               "connection": {"config": conn}})
            p = api("PUT", "/pipelines", json={
                "name": "observatoire_chaine_batch" if typ == "Airflow" else "flux_observatoire",
                "service": fqn, "description": desc, "sourceUrl": url,
                "tasks": [{"name": t, "displayName": t, "description": d} for t, d in taches]})
            pipes[typ] = p["id"]
        except RuntimeError as e:
            print("  ! pipeline", nom, e)

    topic = api("PUT", "/topics", json={
        "name": "prix-carburants-temps-reel", "service": kafka, "partitions": 3, "retentionTime": 604800000,
        "description": TABLES["topic"], "tags": [tag("RGPD.DonneePublique")],
        "owners": [{"id": eq, "type": "team"}]})["id"]

    # --- tables Delta (schéma lu dans le _delta_log)
    ids = {}
    for couche in ("bronze", "silver", "gold"):
        for chemin in sorted(glob.glob(f"{LAKEHOUSE}/{couche}/*")):
            nom = os.path.basename(chemin)
            cols = schema_delta(chemin)
            if cols:
                ids[f"{couche}.{nom}"] = table(lake, "lakehouse", couche, nom, cols,
                                               f"Couche.{couche.capitalize()}", eq)
    qual = f"{LAKEHOUSE}/monitoring/qualite_resultats"
    if os.path.isdir(qual):
        ids["monitoring.qualite_resultats"] = table(lake, "lakehouse", "monitoring", "qualite_resultats",
                                                    schema_delta(qual), "Couche.Service", eq, "RGPD.DonneeTechnique")
    # --- tables PostgreSQL (information_schema)
    for (sch, nom), cols in tables_postgres().items():
        rgpd = "RGPD.DonneeTechnique" if sch == "monitoring" else "RGPD.DonneePublique"
        ids[f"dwh.{sch}.{nom}"] = table(dwh, "dwh", sch, nom, cols, "Couche.Service", eq, rgpd)
    print(f"{len(ids)} tables documentées")

    # --- lignage de bout en bout
    g = ids.get
    af = pipes.get("Airflow")
    aretes = [
        ("topic", topic, "bronze.prix_temps_reel", "Spark Structured Streaming (append idempotent)", None),
        (None, "bronze.prix_temps_reel", "silver.prix_temps_reel", "Streaming : parsing + MERGE", None),
        (None, "bronze.prix_temps_reel", "silver.prix_actuels_rt", "Streaming : dernier prix connu", None),
        (None, "silver.prix_actuels_rt", "dwh.rt.prix_actuels", "Publication JDBC à chaque micro-batch", None),
        (None, "silver.prix_actuels_rt", "dwh.rt.changements_prix", "Détection des hausses / baisses", None),
        (None, "bronze.prix_historique", "silver.prix", "Nettoyage, quarantaine, dédoublonnage, Great Expectations", af),
        (None, "bronze.prix_historique", "silver.stations", "Référentiel des stations", af),
        (None, "silver.stations", "gold.dim_station", "Dimension station", af),
        (None, "silver.prix", "gold.fait_prix_jour", "Agrégation journalière (vue Lambda batch ∪ temps réel)", af),
        (None, "silver.prix_temps_reel", "gold.fait_prix_jour", "Vue Lambda : couche temps réel", af),
        (None, "gold.fait_prix_jour", "gold.cube_prix", "Spark SQL GROUP BY CUBE / ROLLUP", af),
        (None, "gold.dim_station", "gold.cube_prix", "Jointure dimension", af),
        (None, "gold.fait_prix_jour", "gold.evolution_nationale_jour", "Agrégat national", af),
        (None, "gold.fait_prix_jour", "gold.prix_jour_departement", "Agrégat départemental", af),
        (None, "silver.prix", "gold.prix_actuels", "Dernier prix + classements", af),
        (None, "silver.prix", "gold.features_hausse_24h", "Photos quotidiennes + cible 24 h", af),
        (None, "gold.features_hausse_24h", "gold.predictions_hausse_24h", "Modèle MLlib (MLflow, alias production)", af),
        (None, "silver.prix", "gold.reconciliation_lambda", "Réconciliation Lambda : chemin batch", af),
        (None, "silver.prix_temps_reel", "gold.reconciliation_lambda", "Réconciliation Lambda : chemin temps réel", af),
        (None, "gold.reconciliation_lambda", "dwh.monitoring.reconciliation_lambda", "Publication JDBC", af),
        (None, "gold.cube_prix", "dwh.gold.cube_prix", "Publication JDBC", af),
        (None, "gold.prix_actuels", "dwh.gold.prix_actuels", "Publication JDBC", af),
        (None, "gold.dim_station", "dwh.gold.dim_station", "Publication JDBC", af),
        (None, "gold.evolution_nationale_jour", "dwh.gold.evolution_nationale_jour", "Publication JDBC", af),
        (None, "gold.prix_jour_departement", "dwh.gold.prix_jour_departement", "Publication JDBC", af),
        (None, "gold.predictions_hausse_24h", "dwh.gold.predictions_hausse_24h", "Publication JDBC", af),
    ]
    n = 0
    for typ, src, dst, desc, pipe in aretes:
        sid = src if typ == "topic" else g(src)
        if sid and g(dst):
            lignage(sid, g(dst), "topic" if typ == "topic" else "table", "table", desc, pipe)
            n += 1
    print(f"{n} liens de lignage créés")


if __name__ == "__main__":
    main()

"""
Déploiement « as code » du flux Apache NiFi de l'Observatoire des carburants (API REST NiFi 1.28).

Groupe « Observatoire carburants »
 ├── 1. Temps réel (toutes les 10 min)
 │     InvokeHTTP (API Opendatasoft, export JSON) → SplitJson ($.*) → EvaluateJsonPath (id)
 │     → PublishKafka_2_6 (topic prix-carburants-temps-reel, clé = id station)
 └── 2. Historique (batch, déclenché par Airflow en RUN_ONCE)
       GenerateFlowFile (liste des années) → SplitText → ExtractText (annee) → InvokeHTTP (ZIP annuel)
       → UnpackContent → PutFile (/data/landing/historique/annee=AAAA/)

Usage : python deploy_flow.py [--force]   (--force supprime et recrée le groupe)
"""
import os
import sys
import time

import requests

API = os.environ.get("NIFI_API", "http://localhost:8091/nifi-api")
KAFKA = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC = os.environ.get("KAFKA_TOPIC", "prix-carburants-temps-reel")
ROOT_GROUP_NAME = "Observatoire carburants"

API_FIELDS = ",".join([
    "id", "latitude", "longitude", "cp", "pop", "adresse", "ville",
    "departement", "code_departement", "region", "code_region",
    "horaires_automate_24_24", "services_service",
    "gazole_prix", "gazole_maj", "sp95_prix", "sp95_maj", "e85_prix", "e85_maj",
    "gplc_prix", "gplc_maj", "e10_prix", "e10_maj", "sp98_prix", "sp98_maj",
    "carburants_rupture_temporaire", "carburants_rupture_definitive",
])
API_URL = ("https://data.economie.gouv.fr/api/explore/v2.1/catalog/datasets/"
           "prix-des-carburants-en-france-flux-instantane-v2/exports/json?select=" + API_FIELDS)
HIST_URL = "https://donnees.roulez-eco.fr/opendata/annee/${annee}"

STD = "org.apache.nifi.processors.standard."
S = requests.Session()


def call(method, path, **kw):
    r = S.request(method, API + path, timeout=60, **kw)
    if r.status_code >= 400:
        raise RuntimeError(f"{method} {path} -> {r.status_code}: {r.text[:500]}")
    return r.json() if r.text else {}


def wait_nifi():
    for _ in range(60):
        try:
            call("GET", "/flow/about")
            return
        except Exception:
            time.sleep(5)
    sys.exit("NiFi ne répond pas")


def create_group(parent, name, x, y):
    body = {"revision": {"version": 0}, "component": {"name": name, "position": {"x": x, "y": y}}}
    return call("POST", f"/process-groups/{parent}/process-groups", json=body)["id"]


def create_processor(pg, ptype, name, x, y, props=None, schedule=None, strategy="TIMER_DRIVEN",
                     auto_terminate=(), comments=""):
    body = {"revision": {"version": 0},
            "component": {"type": ptype, "name": name, "position": {"x": x, "y": y}}}
    p = call("POST", f"/process-groups/{pg}/processors", json=body)
    # Les propriétés peuvent être données par nom interne ou par nom affiché
    descriptors = p["component"]["config"]["descriptors"]
    by_display = {d["displayName"]: k for k, d in descriptors.items()}
    resolved = {}
    for k, v in (props or {}).items():
        resolved[k if k in descriptors else by_display.get(k, k)] = v
    config = {"properties": resolved, "autoTerminatedRelationships": list(auto_terminate),
              "schedulingStrategy": strategy, "comments": comments}
    if schedule:
        config["schedulingPeriod"] = schedule
    body = {"revision": p["revision"], "component": {"id": p["id"], "config": config}}
    p = call("PUT", f"/processors/{p['id']}", json=body)
    # Les erreurs « relation non connectée / pas de connexion amont » disparaissent une fois les
    # connexions créées : on n'affiche que les vraies erreurs de configuration.
    errors = [e for e in p["component"].get("validationErrors") or []
              if "Relationship" not in e and "Upstream Connections" not in e]
    if errors:
        print(f"  ! {name} : {errors}")
    print(f"  + processeur {name}")
    return p["id"]


def connect(pg, src, dst, rels, name=""):
    body = {"revision": {"version": 0}, "component": {
        "name": name,
        "source": {"id": src, "groupId": pg, "type": "PROCESSOR"},
        "destination": {"id": dst, "groupId": pg, "type": "PROCESSOR"},
        "selectedRelationships": rels,
        "backPressureObjectThreshold": 20000,
        "backPressureDataSizeThreshold": "2 GB"}}
    call("POST", f"/process-groups/{pg}/connections", json=body)


def set_state(proc_id, state):
    p = call("GET", f"/processors/{proc_id}")
    call("PUT", f"/processors/{proc_id}/run-status",
         json={"revision": p["revision"], "state": state})


def delete_group(pg_id):
    call("PUT", f"/flow/process-groups/{pg_id}", json={"id": pg_id, "state": "STOPPED"})
    time.sleep(3)
    # vider les files d'attente puis supprimer
    req = call("POST", f"/process-groups/{pg_id}/empty-all-connections-requests")
    time.sleep(2)
    call("DELETE", f"/process-groups/{pg_id}/empty-all-connections-requests/{req['dropRequest']['id']}")
    for sub in call("GET", f"/process-groups/{pg_id}/process-groups")["processGroups"]:
        delete_group(sub["id"])
    g = call("GET", f"/process-groups/{pg_id}")
    call("DELETE", f"/process-groups/{pg_id}?version={g['revision']['version']}")


def main():
    wait_nifi()
    root = call("GET", "/flow/process-groups/root")["processGroupFlow"]["id"]
    existing = [g for g in call("GET", f"/process-groups/{root}/process-groups")["processGroups"]
                if g["component"]["name"] == ROOT_GROUP_NAME]
    if existing:
        if "--force" not in sys.argv:
            print(f"Le groupe « {ROOT_GROUP_NAME} » existe déjà : rien à faire (--force pour recréer).")
            return
        print("Suppression de l'ancien flux…")
        delete_group(existing[0]["id"])

    print(f"Création du flux NiFi « {ROOT_GROUP_NAME} »")
    main_pg = create_group(root, ROOT_GROUP_NAME, 0, 0)

    # ------------------------------------------------ 1. chemin temps réel
    rt = create_group(main_pg, "1. Temps reel - API vers Kafka (10 min)", 0, 0)
    get_api = create_processor(
        rt, STD + "InvokeHTTP", "Recuperer flux instantane (API)", 0, 0,
        props={"HTTP Method": "GET", "Remote URL": API_URL,
               "Connection Timeout": "30 secs", "Socket Read Timeout": "120 secs"},
        schedule="10 min",
        auto_terminate=["Original", "Retry", "No Retry", "Failure"],
        comments="Export JSON complet du flux instantané v2 (≈ 9 850 stations), toutes les 10 minutes.")
    split = create_processor(
        rt, STD + "SplitJson", "Decouper par station", 0, 250,
        props={"JsonPath Expression": "$.*"}, auto_terminate=["original", "failure"])
    extract = create_processor(
        rt, STD + "EvaluateJsonPath", "Extraire id station", 0, 500,
        props={"Destination": "flowfile-attribute", "station_id": "$.id"},
        auto_terminate=["unmatched", "failure"])
    publish = create_processor(
        rt, "org.apache.nifi.processors.kafka.pubsub.PublishKafka_2_6", "Publier dans Kafka", 0, 750,
        props={"bootstrap.servers": KAFKA, "topic": TOPIC, "acks": "all",
               "use-transactions": "false", "kafka-key": "${station_id}",
               "compression.type": "gzip"},
        auto_terminate=["success"])
    connect(rt, get_api, split, ["Response"], "reponse API")
    connect(rt, split, extract, ["split"], "1 station")
    connect(rt, extract, publish, ["matched"], "station identifiee")
    connect(rt, publish, publish, ["failure"], "nouvel essai")

    # ------------------------------------------------ 2. chemin batch (historique)
    hist = create_group(main_pg, "2. Historique - archives annuelles vers landing", 500, 0)
    gen = create_processor(
        hist, STD + "GenerateFlowFile", "Liste des annees", 0, 0,
        props={"Custom Text": "2024\n2025\n${now():format('yyyy')}", "Batch Size": "1"},
        schedule="1 day",
        comments="Déclenché par Airflow (RUN_ONCE). Années 2024 → année en cours.")
    split_years = create_processor(
        hist, STD + "SplitText", "Une annee par flowfile", 0, 250,
        props={"Line Split Count": "1", "Remove Trailing Newlines": "true"},
        auto_terminate=["original", "failure"])
    extract_year = create_processor(
        hist, STD + "ExtractText", "Extraire annee", 0, 500,
        props={"annee": "^(\\d{4})"}, auto_terminate=["unmatched"])
    dl = create_processor(
        hist, STD + "InvokeHTTP", "Telecharger archive annuelle", 0, 750,
        props={"HTTP Method": "GET", "Remote URL": HIST_URL,
               "Connection Timeout": "30 secs", "Socket Read Timeout": "600 secs"},
        auto_terminate=["Original", "Retry", "No Retry", "Failure"])
    unzip = create_processor(
        hist, STD + "UnpackContent", "Dezipper", 0, 1000,
        props={"Packaging Format": "zip"}, auto_terminate=["original", "failure"])
    put = create_processor(
        hist, STD + "PutFile", "Ecrire dans landing", 0, 1250,
        props={"Directory": "/data/landing/historique/annee=${annee}",
               "Conflict Resolution Strategy": "replace",
               "Create Missing Directories": "true"},
        auto_terminate=["success"])
    connect(hist, gen, split_years, ["success"])
    connect(hist, put, put, ["failure"], "nouvel essai")
    connect(hist, split_years, extract_year, ["splits"])
    connect(hist, extract_year, dl, ["matched"])
    connect(hist, dl, unzip, ["Response"])
    connect(hist, unzip, put, ["success"])

    # Démarrage : tout le temps réel ; l'historique attend le déclenchement Airflow
    call("PUT", f"/flow/process-groups/{rt}", json={"id": rt, "state": "RUNNING"})
    for p in (split_years, extract_year, dl, unzip, put):
        set_state(p, "RUNNING")
    print("Flux déployé. Temps réel démarré ; historique prêt (GenerateFlowFile id =", gen, ")")


if __name__ == "__main__":
    main()

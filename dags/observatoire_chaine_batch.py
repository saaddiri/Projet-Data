"""
DAG principal — chaîne batch quotidienne de l'Observatoire des prix des carburants (architecture Lambda).

verifier_sources → declencher_nifi_historique → attendre_landing → bronze → silver (+ Great Expectations)
→ gold (étoile + cube) → features_ml → [entraînement hebdomadaire] → prediction → catalogue OpenMetadata

Le chemin temps réel (NiFi → Kafka → Spark Streaming) tourne en continu, hors DAG.
"""
import os
import time
import zipfile
from datetime import datetime, timedelta

import pendulum
import requests
from airflow import DAG
from airflow.exceptions import AirflowSkipException
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import BranchPythonOperator, PythonOperator
from airflow.sensors.python import PythonSensor

NIFI_API = os.environ.get("NIFI_API", "http://nifi:8080/nifi-api")
LANDING = os.environ.get("LANDING", "/data/landing")
LAKEHOUSE = os.environ.get("LAKEHOUSE", "/data/lakehouse")
API_URL = ("https://data.economie.gouv.fr/api/explore/v2.1/catalog/datasets/"
           "prix-des-carburants-en-france-flux-instantane-v2/records?limit=1")
ANNUEL_URL = "https://donnees.roulez-eco.fr/opendata/annee/{}"
# Un seul job Spark à la fois dans le conteneur Airflow (pool « spark » à 1 place, créé au démarrage).
# Mémoire : 2 Go de tas + hors tas plafonné ≈ 2,8 Go, sous la limite de 3,5 Go du conteneur (Airflow ≈ 0,3 Go).
SPARK = ("/opt/spark-venv/bin/spark-submit --master local[2] --driver-memory 2g "
         "--conf 'spark.driver.extraJavaOptions=-XX:MaxDirectMemorySize=384m -XX:MaxMetaspaceSize=384m' "
         "--conf spark.ui.enabled=false /opt/project/jobs/")
MODELE = "prevision_hausse_prix_24h"


def verifier_sources():
    """Vérifie que les deux sources (API temps réel, archive annuelle) répondent."""
    r = requests.get(API_URL, timeout=30)
    r.raise_for_status()
    nb = r.json().get("total_count", 0)
    h = requests.head(ANNUEL_URL.format(datetime.now().year), timeout=30)
    h.raise_for_status()
    print(f"API temps réel : {nb} stations ; archive {datetime.now().year} : {h.headers.get('Content-Length')} octets")
    if nb < 5000:
        raise ValueError(f"Nombre de stations anormalement bas : {nb}")


def declencher_nifi_historique(ti):
    """Lance une exécution du groupe NiFi « Historique » (RUN_ONCE). Si NiFi est arrêté,
    téléchargement direct en secours (même résultat dans la landing zone)."""
    debut = time.time()
    ti.xcom_push(key="debut", value=debut)
    try:
        res = requests.get(f"{NIFI_API}/flow/search-results", params={"q": "Liste des annees"}, timeout=15)
        pid = res.json()["searchResultsDTO"]["processorResults"][0]["id"]
        proc = requests.get(f"{NIFI_API}/processors/{pid}", timeout=15).json()
        requests.put(f"{NIFI_API}/processors/{pid}/run-status",
                     json={"revision": proc["revision"], "state": "RUN_ONCE"}, timeout=15).raise_for_status()
        ti.xcom_push(key="mode", value="nifi")
        print("Téléchargement déclenché dans NiFi (RUN_ONCE)")
    except Exception as e:
        print(f"NiFi indisponible ({e}) : téléchargement direct de secours")
        ti.xcom_push(key="mode", value="secours")
        for annee in range(2024, datetime.now().year + 1):
            dossier = f"{LANDING}/historique/annee={annee}"
            if annee < datetime.now().year and os.path.isdir(dossier) and os.listdir(dossier):
                continue
            os.makedirs(dossier, exist_ok=True)
            zip_path = f"/tmp/annuel_{annee}.zip"
            with requests.get(ANNUEL_URL.format(annee), stream=True, timeout=600) as r:
                r.raise_for_status()
                with open(zip_path, "wb") as f:
                    for bloc in r.iter_content(1 << 20):
                        f.write(bloc)
            zipfile.ZipFile(zip_path).extractall(dossier)
            os.remove(zip_path)


def landing_prete(ti):
    """Le fichier de l'année en cours a été réécrit après le déclenchement et sa taille est stable."""
    debut = ti.xcom_pull(task_ids="declencher_nifi_historique", key="debut")
    dossier = f"{LANDING}/historique/annee={datetime.now().year}"
    if not os.path.isdir(dossier):
        return False
    fichiers = [os.path.join(dossier, f) for f in os.listdir(dossier) if f.endswith(".xml")]
    if not fichiers:
        return False
    f = fichiers[0]
    taille = os.path.getsize(f)
    time.sleep(15)
    return os.path.getmtime(f) >= debut - 5 and os.path.getsize(f) == taille and taille > 1_000_000


def choisir_entrainement(**ctx):
    """Réentraînement le lundi, ou si aucun modèle n'existe encore."""
    if not os.path.exists(f"{LAKEHOUSE}/models/{MODELE}_meta.json"):
        return "ml_entrainement"
    if pendulum.now("Europe/Paris").day_of_week == pendulum.MONDAY or ctx["params"].get("forcer_entrainement"):
        return "ml_entrainement"
    return "pas_d_entrainement"


def catalogue_disponible():
    try:
        requests.get("http://openmetadata:8585/api/v1/system/version", timeout=5).raise_for_status()
    except Exception:
        raise AirflowSkipException("OpenMetadata n'est pas démarré (profil governance) : catalogue non mis à jour")


default_args = {
    "owner": "equipe-observatoire",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "execution_timeout": timedelta(hours=1),
}

with DAG(
    dag_id="observatoire_chaine_batch",
    description="Chaîne batch quotidienne : NiFi → Bronze → Silver (qualité) → Gold → ML",
    start_date=pendulum.datetime(2026, 12, 1, tz="Europe/Paris"),
    schedule="30 5 * * *",
    catchup=False,
    is_paused_upon_creation=False,   # actif dès le premier démarrage
    max_active_runs=1,
    default_args=default_args,
    params={"forcer_entrainement": False},
    tags=["observatoire", "batch", "lambda"],
    doc_md=__doc__,
) as dag:
    t_sources = PythonOperator(task_id="verifier_sources", python_callable=verifier_sources)
    t_nifi = PythonOperator(task_id="declencher_nifi_historique", python_callable=declencher_nifi_historique)
    t_landing = PythonSensor(task_id="attendre_landing", python_callable=landing_prete,
                             poke_interval=30, timeout=1800, mode="reschedule")
    t_bronze = BashOperator(task_id="bronze", pool="spark", bash_command=SPARK + "bronze_historique.py --incremental")
    t_silver = BashOperator(task_id="silver_qualite", pool="spark", bash_command=SPARK + "silver.py --incremental")
    t_gold = BashOperator(task_id="gold_cube", pool="spark", bash_command=SPARK + "gold.py",
                          execution_timeout=timedelta(hours=1, minutes=30))
    t_features = BashOperator(task_id="features_ml", pool="spark", bash_command=SPARK + "features_ml.py 180")
    t_branche = BranchPythonOperator(task_id="reentrainer_ou_non", python_callable=choisir_entrainement)
    t_train = BashOperator(task_id="ml_entrainement", pool="spark", bash_command=SPARK + "ml_train.py",
                           execution_timeout=timedelta(hours=2))
    t_skip = EmptyOperator(task_id="pas_d_entrainement")
    t_predict = BashOperator(task_id="ml_prediction", pool="spark", bash_command=SPARK + "ml_predict.py",
                             trigger_rule="none_failed_min_one_success")
    t_om_check = PythonOperator(task_id="catalogue_disponible", python_callable=catalogue_disponible)
    t_om = BashOperator(task_id="catalogue_openmetadata",
                        bash_command="python /opt/project/governance/openmetadata_catalogue.py",
                        env={"OM_HOST": "http://openmetadata:8585"}, append_env=True)

    t_sources >> t_nifi >> t_landing >> t_bronze >> t_silver >> t_gold >> t_features >> t_branche
    t_branche >> [t_train, t_skip] >> t_predict >> t_om_check >> t_om

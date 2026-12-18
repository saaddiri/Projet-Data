"""
DAG horaire — recalcule la probabilité de hausse du prix dans les 24 h pour toutes les stations
à partir des derniers prix (batch + temps réel), avec le modèle MLflow « production ».
Contrôle aussi la fraîcheur du flux temps réel (alerte si plus de 30 min sans nouveau message).
"""
import os
from datetime import timedelta

import pendulum
import psycopg2
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

# Un seul job Spark à la fois dans le conteneur Airflow (pool « spark » à 1 place, créé au démarrage).
# Mémoire : 2 Go de tas + hors tas plafonné ≈ 2,8 Go, sous la limite de 3,5 Go du conteneur (Airflow ≈ 0,3 Go).
SPARK = ("/opt/spark-venv/bin/spark-submit --master local[2] --driver-memory 2g "
         "--conf 'spark.driver.extraJavaOptions=-XX:MaxDirectMemorySize=384m -XX:MaxMetaspaceSize=384m' "
         "--conf spark.ui.enabled=false /opt/project/jobs/")


def verifier_fraicheur_temps_reel():
    conn = psycopg2.connect(host=os.environ["DWH_HOST"], dbname=os.environ["DWH_DB"],
                            user=os.environ["DWH_USER"], password=os.environ["DWH_PASSWORD"])
    with conn, conn.cursor() as cur:
        cur.execute("SELECT EXTRACT(EPOCH FROM now() - max(traite_le)) / 60 FROM monitoring.streaming_batches")
        minutes = cur.fetchone()[0]
    print(f"Dernier micro-batch temps réel il y a {minutes:.1f} min")
    if minutes is None or minutes > 30:
        raise RuntimeError(f"Flux temps réel interrompu depuis {minutes} minutes (NiFi / Kafka / streaming ?)")


with DAG(
    dag_id="observatoire_prediction_horaire",
    description="Prédiction horaire des hausses de prix à 24 h + contrôle de fraîcheur du temps réel",
    start_date=pendulum.datetime(2026, 12, 1, tz="Europe/Paris"),
    schedule="15 * * * *",
    catchup=False,
    is_paused_upon_creation=False,   # actif dès le premier démarrage
    max_active_runs=1,
    default_args={"owner": "equipe-observatoire", "retries": 1, "retry_delay": timedelta(minutes=5),
                  "execution_timeout": timedelta(minutes=40)},
    tags=["observatoire", "ml", "temps-reel"],
    doc_md=__doc__,
) as dag:
    fraicheur = PythonOperator(task_id="fraicheur_temps_reel", python_callable=verifier_fraicheur_temps_reel)
    prediction = BashOperator(task_id="ml_prediction", pool="spark", bash_command=SPARK + "ml_predict.py",
                              trigger_rule="all_done")
    fraicheur >> prediction

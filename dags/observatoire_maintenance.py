"""
DAG hebdomadaire — maintenance du lakehouse Delta : OPTIMIZE (compactage des petits fichiers,
surtout ceux écrits par le streaming) puis VACUUM (suppression des fichiers obsolètes > 7 jours).
"""
from datetime import timedelta

import pendulum
from airflow import DAG
from airflow.operators.bash import BashOperator

with DAG(
    dag_id="observatoire_maintenance",
    description="OPTIMIZE + VACUUM des tables Delta",
    start_date=pendulum.datetime(2026, 12, 1, tz="Europe/Paris"),
    schedule="0 3 * * 0",
    catchup=False,
    is_paused_upon_creation=False,   # actif dès le premier démarrage
    default_args={"owner": "equipe-observatoire", "retries": 0, "execution_timeout": timedelta(hours=1)},
    tags=["observatoire", "maintenance"],
    doc_md=__doc__,
) as dag:
    BashOperator(task_id="optimize_vacuum", pool="spark",
                 bash_command="/opt/spark-venv/bin/spark-submit --master local[2] --driver-memory 2g "
                              "--conf 'spark.driver.extraJavaOptions=-XX:MaxDirectMemorySize=384m -XX:MaxMetaspaceSize=384m' "
                              "--conf spark.ui.enabled=false /opt/project/jobs/maintenance_delta.py")

# Image « plateforme » : Airflow 2.9 + Java 17 + environnement Spark isolé
# (PySpark 3.5, Delta Lake, Great Expectations, MLflow).
# Elle sert à 3 services : airflow, spark-streaming et mlflow.
FROM apache/airflow:2.9.1

USER root
RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps curl unzip \
 && apt-get clean && rm -rf /var/lib/apt/lists/* \
 && mkdir -p /opt/spark-venv /data/lakehouse /data/landing /mlflow \
 && chown -R airflow:root /opt/spark-venv /data /mlflow
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 \
    SPARK_VENV=/opt/spark-venv \
    PYSPARK_PYTHON=/opt/spark-venv/bin/python \
    PYSPARK_DRIVER_PYTHON=/opt/spark-venv/bin/python \
    TZ=Europe/Paris

USER airflow
# Environnement virtuel séparé : évite les conflits avec les contraintes de dépendances d'Airflow
COPY requirements-spark.txt /tmp/requirements-spark.txt
RUN python -m venv /opt/spark-venv \
 && /opt/spark-venv/bin/pip install --no-cache-dir --upgrade pip \
 && /opt/spark-venv/bin/pip install --no-cache-dir -r /tmp/requirements-spark.txt

# Pré-téléchargement des JARs (Delta, Kafka, XML, JDBC PostgreSQL) directement dans Spark :
# aucun téléchargement au démarrage des jobs.
COPY --chown=airflow:root fetch_jars.py /tmp/fetch_jars.py
RUN /opt/spark-venv/bin/python /tmp/fetch_jars.py \
 && cp ~/.ivy2/jars/*.jar /opt/spark-venv/lib/python3.12/site-packages/pyspark/jars/ \
 && rm -rf ~/.ivy2 /tmp/fetch_jars.py

ENV PATH="/home/airflow/.local/bin:${PATH}" \
    PYTHONPATH=/opt/project/jobs

# PySpark 3.5 importe « distutils » (supprimé de Python 3.12) : fourni par setuptools.
# Télémétrie Great Expectations désactivée (confidentialité + pas d'accès sortant inutile).
# MLflow 2.19 est incompatible avec SQLAlchemy 2.1 : version fixée en 2.0.x.
RUN /opt/spark-venv/bin/pip install --no-cache-dir "setuptools<75" "sqlalchemy>=2.0,<2.1"
ENV GX_ANALYTICS_ENABLED=False

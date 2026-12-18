"""
Prédiction en production : probabilité de hausse du prix dans les 24 h pour chaque station × carburant,
calculée sur l'état actuel des prix (batch + temps réel). Résultat : gold/predictions_hausse_24h
(+ historique) et PostgreSQL gold.predictions_hausse_24h (dashboard Superset).
"""
import datetime as dt
import json

import mlflow
import mlflow.spark
from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F

from common.config import GOLD, GOLD_DIM_STATION, GOLD_PREDICTIONS, LAKEHOUSE, MLFLOW_TRACKING_URI
from common.features import construire
from features_ml import evenements
from common.spark import get_spark, write_dwh

MODELE = "prevision_hausse_prix_24h"


def charger_modele():
    try:
        mlflow.set_tracking_uri(MLFLOW_TRACKING_URI)
        m = mlflow.spark.load_model(f"models:/{MODELE}@production")
        version = mlflow.MlflowClient().get_model_version_by_alias(MODELE, "production").version
        return m, f"mlflow:v{version}"
    except Exception as e:  # MLflow indisponible : copie du modèle dans le lakehouse
        print(f"MLflow indisponible ({e.__class__.__name__}), modèle chargé depuis le lakehouse")
        meta = json.load(open(f"{LAKEHOUSE}/models/{MODELE}_meta.json"))
        return PipelineModel.load(f"{LAKEHOUSE}/models/{MODELE}"), f"lakehouse:v{meta['version']}"


def main():
    spark = get_spark("observatoire-ml-predict", shuffle_partitions=8)
    maintenant = dt.datetime.now()
    aujourd_hui = maintenant.date().isoformat()
    stations = spark.read.format("delta").load(GOLD_DIM_STATION)
    feats = construire(evenements(spark), stations, aujourd_hui, aujourd_hui,
                       heure=maintenant.hour, avec_cible=False)
    modele, version = charger_modele()
    pred = (modele.transform(feats)
            .withColumn("proba_hausse_24h", F.round(vector_to_array("probability")[1], 4))
            .select("station_id", "carburant", "prix", "maj_ts", "proba_hausse_24h",
                    F.col("prediction").cast("int").alias("hausse_prevue"),
                    F.lit(version).alias("version_modele"), F.current_timestamp().alias("calcule_le"))
            .join(stations.select("station_id", "adresse", "ville", "cp", "code_departement", "departement",
                                  "region", "latitude", "longitude"), "station_id"))
    pred.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(GOLD_PREDICTIONS)
    pred = spark.read.format("delta").load(GOLD_PREDICTIONS)
    pred.write.format("delta").mode("append").save(f"{GOLD}/predictions_historique")
    write_dwh(pred, "gold.predictions_hausse_24h")
    s = pred.agg(F.count("*").alias("n"), F.avg("hausse_prevue").alias("t")).first()
    print(f"{s.n:,} prédictions ({version}), {s.t:.1%} de hausses prévues dans les 24 h".replace(",", " "))
    spark.stop()


if __name__ == "__main__":
    main()

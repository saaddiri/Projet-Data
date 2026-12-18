"""
MACHINE LEARNING — Spark MLlib + MLflow : prévision d'une hausse du prix dans les 24 h.

  - découpage temporel : les 30 derniers jours servent de jeu de test (pas de mélange passé / futur) ;
  - 3 modèles comparés : régression logistique (référence), forêt aléatoire, gradient boosting ;
  - classes déséquilibrées : pondération des exemples (weightCol) ;
  - chaque modèle = 1 run MLflow (paramètres, métriques, importance des variables, modèle) ;
  - le meilleur (AUC-PR) est enregistré dans le Model Registry avec l'alias « production ».
"""
import json
import os
import sys
import tempfile

import mlflow
import mlflow.spark
from mlflow.tracking import MlflowClient
from pyspark.ml import Pipeline
from pyspark.ml.classification import GBTClassifier, LogisticRegression, RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import OneHotEncoder, StandardScaler, StringIndexer, VectorAssembler
from pyspark.sql import functions as F

from common.config import GOLD_FEATURES_ML, LAKEHOUSE, MLFLOW_TRACKING_URI
from common.features import FEATURES_NUM
from common.spark import get_spark

EXPERIENCE = "observatoire_hausse_prix_24h"
MODELE = "prevision_hausse_prix_24h"
CIBLE = "hausse_24h"
MAX_TRAIN = int(os.environ.get("ML_MAX_TRAIN", "1200000"))
PIP_MODELE = ["pyspark==3.5.5", "mlflow==2.19.0"]


def metriques(pred):
    ev = BinaryClassificationEvaluator(labelCol=CIBLE, rawPredictionCol="rawPrediction")
    m = {"auc_roc": ev.evaluate(pred, {ev.metricName: "areaUnderROC"}),
         "auc_pr": ev.evaluate(pred, {ev.metricName: "areaUnderPR"})}
    c = pred.groupBy(CIBLE, "prediction").count().collect()
    cm = {(int(r[CIBLE]), int(r.prediction)): r["count"] for r in c}
    tp, fp = cm.get((1, 1), 0), cm.get((0, 1), 0)
    fn, tn = cm.get((1, 0), 0), cm.get((0, 0), 0)
    m["precision"] = tp / (tp + fp) if tp + fp else 0.0
    m["rappel"] = tp / (tp + fn) if tp + fn else 0.0
    m["f1"] = 2 * m["precision"] * m["rappel"] / (m["precision"] + m["rappel"]) if m["precision"] + m["rappel"] else 0.0
    m["exactitude"] = (tp + tn) / max(tp + tn + fp + fn, 1)
    return m, {"VP": tp, "FP": fp, "FN": fn, "VN": tn}


def main():
    spark = get_spark("observatoire-ml-train", shuffle_partitions=16)
    mlflow.set_tracking_uri(MLFLOW_TRACKING_URI)
    mlflow.set_experiment(EXPERIENCE)

    data = spark.read.format("delta").load(GOLD_FEATURES_ML).na.drop(subset=FEATURES_NUM + [CIBLE])
    coupure = data.agg(F.date_sub(F.max("date"), 30)).first()[0]
    train, test = data.where(F.col("date") <= coupure), data.where(F.col("date") > coupure)
    n_train = train.count()
    if n_train > MAX_TRAIN:
        train = train.sample(fraction=MAX_TRAIN / n_train, seed=42)
    taux = train.agg(F.avg(CIBLE)).first()[0]
    poids = F.when(F.col(CIBLE) == 1, 0.5 / taux).otherwise(0.5 / (1 - taux))
    train = train.withColumn("poids", poids).cache()
    test = test.cache()
    n_tr, n_te = train.count(), test.count()
    print(f"Apprentissage : {n_tr:,} lignes (≤ {coupure}) | test : {n_te:,} lignes | taux de hausse {taux:.1%}")

    prep = [StringIndexer(inputCol="carburant", outputCol="carburant_idx", handleInvalid="keep"),
            OneHotEncoder(inputCols=["carburant_idx"], outputCols=["carburant_vec"]),
            VectorAssembler(inputCols=FEATURES_NUM + ["carburant_vec"], outputCol="features_brutes",
                            handleInvalid="keep")]
    modeles = {
        "regression_logistique": (
            [StandardScaler(inputCol="features_brutes", outputCol="features")],
            LogisticRegression(labelCol=CIBLE, featuresCol="features", weightCol="poids",
                               maxIter=50, regParam=0.01, elasticNetParam=0.0)),
        "foret_aleatoire": (
            [], RandomForestClassifier(labelCol=CIBLE, featuresCol="features_brutes", weightCol="poids",
                                       numTrees=60, maxDepth=10, subsamplingRate=0.7, seed=42)),
        "gradient_boosting": (
            [], GBTClassifier(labelCol=CIBLE, featuresCol="features_brutes", weightCol="poids",
                              maxIter=40, maxDepth=6, stepSize=0.1, seed=42)),
    }
    if len(sys.argv) > 1:
        modeles = {k: v for k, v in modeles.items() if k in sys.argv[1:]}

    resultats = {}
    for nom, (extra, algo) in modeles.items():
        with mlflow.start_run(run_name=nom) as run:
            pipeline = Pipeline(stages=prep + extra + [algo]).fit(train)
            pred = pipeline.transform(test)
            m, cm = metriques(pred)
            mlflow.log_params({"algorithme": algo.__class__.__name__, "nb_train": n_tr, "nb_test": n_te,
                               "date_coupure": str(coupure), "taux_hausse_train": round(taux, 4),
                               "variables": ",".join(FEATURES_NUM + ["carburant"])})
            mlflow.log_params({p.name: v for p, v in algo.extractParamMap().items()
                               if p.name in ("maxIter", "maxDepth", "numTrees", "regParam", "stepSize",
                                             "subsamplingRate", "elasticNetParam")})
            mlflow.log_metrics(m)
            mlflow.log_dict(cm, "matrice_confusion.json")
            modele_final = pipeline.stages[-1]
            if hasattr(modele_final, "featureImportances"):
                noms = FEATURES_NUM + [f"carburant_{i}" for i in range(4)]
                imp = sorted(zip(noms, modele_final.featureImportances.toArray().tolist()),
                             key=lambda x: -x[1])
                mlflow.log_dict(dict(imp), "importance_variables.json")
                print("   importance :", ", ".join(f"{n}={v:.3f}" for n, v in imp[:6]))
            # pip_requirements explicites : sinon MLflow « devine » les dépendances en rechargeant le modèle
            # dans un 2e processus, donc une 2e JVM Spark -> dépassement mémoire du conteneur Airflow.
            mlflow.spark.log_model(pipeline, "modele", registered_model_name=MODELE,
                                   dfs_tmpdir=tempfile.mkdtemp(), pip_requirements=PIP_MODELE)
            resultats[nom] = (m, run.info.run_id, pipeline)
            print(f"[{nom}] " + " | ".join(f"{k}={v:.4f}" for k, v in m.items()), flush=True)

    # Meilleur modèle (AUC-PR) -> alias « production » + copie dans le lakehouse
    meilleur = max(resultats, key=lambda k: resultats[k][0]["auc_pr"])
    client = MlflowClient()
    version = [v for v in client.search_model_versions(f"name='{MODELE}'")
               if v.run_id == resultats[meilleur][1]][0]
    client.set_registered_model_alias(MODELE, "production", version.version)
    client.update_model_version(MODELE, version.version,
                                description=f"{meilleur} — AUC-PR {resultats[meilleur][0]['auc_pr']:.3f}")
    resultats[meilleur][2].write().overwrite().save(f"{LAKEHOUSE}/models/{MODELE}")
    with open(f"{LAKEHOUSE}/models/{MODELE}_meta.json", "w") as f:
        json.dump({"modele": meilleur, "version": version.version, "metriques": resultats[meilleur][0]}, f)
    print(f"Meilleur modèle : {meilleur} (version {version.version}) -> alias « production »")
    spark.stop()


if __name__ == "__main__":
    main()

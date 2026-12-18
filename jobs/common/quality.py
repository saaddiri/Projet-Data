"""
Contrôle de la qualité des données avec Great Expectations (API GX 1.x, moteur Spark).

Chaque validation :
  - exécute une suite d'attentes (expectations) sur un DataFrame Spark ;
  - historise le résultat de chaque attente dans Delta (monitoring/qualite_resultats)
    et dans PostgreSQL (monitoring.qualite_resultats, affiché dans Grafana / Superset) ;
  - lève une exception si une attente « bloquante » échoue (la tâche Airflow passe alors en échec).
"""
import json
import uuid
from datetime import datetime

import great_expectations as gx
from pyspark.sql import DataFrame, SparkSession

from common.config import QUALITY_RESULTS
from common.spark import write_dwh


class QualiteBloquanteError(Exception):
    """Une attente bloquante a échoué : la chaîne ne doit pas publier ces données."""


def valider(spark: SparkSession, df: DataFrame, nom_table: str, attentes: list,
            bloquantes: tuple = ()) -> dict:
    """
    attentes   : liste d'objets gx.expectations.* (peuvent porter un paramètre `mostly`)
    bloquantes : noms de types d'attentes (ex. "expect_column_values_to_not_be_null") dont l'échec
                 doit arrêter la chaîne.
    """
    context = gx.get_context(mode="ephemeral")
    source = context.data_sources.add_spark(name="lakehouse")
    asset = source.add_dataframe_asset(name=nom_table)
    batch_def = asset.add_batch_definition_whole_dataframe("complet")
    suite = context.suites.add(gx.ExpectationSuite(name=f"suite_{nom_table}"))
    for a in attentes:
        suite.add_expectation(a)
    validation = context.validation_definitions.add(
        gx.ValidationDefinition(name=f"validation_{nom_table}", data=batch_def, suite=suite))
    resultat = validation.run(batch_parameters={"dataframe": df})

    run_id = str(uuid.uuid4())[:8]
    maintenant = datetime.now()
    lignes, echecs_bloquants = [], []
    for r in resultat.results:
        cfg = r.expectation_config
        res = r.result or {}
        colonne = cfg.kwargs.get("column") or ",".join(cfg.kwargs.get("column_list", []) or [])
        lignes.append((run_id, nom_table, cfg.type, colonne,
                       json.dumps({k: v for k, v in cfg.kwargs.items() if k not in ("batch_id",)}, default=str),
                       bool(r.success), int(res.get("element_count") or 0),
                       int(res.get("unexpected_count") or 0), float(res.get("unexpected_percent") or 0.0),
                       cfg.type in bloquantes, maintenant))
        if not r.success and cfg.type in bloquantes:
            echecs_bloquants.append(f"{cfg.type}({colonne})")

    schema = ("run_id string, table_controlee string, attente string, colonne string, parametres string, "
              "succes boolean, nb_lignes long, nb_anomalies long, pct_anomalies double, bloquante boolean, "
              "controle_le timestamp")
    res_df = spark.createDataFrame(lignes, schema)
    res_df.write.format("delta").mode("append").save(QUALITY_RESULTS)
    write_dwh(res_df, "monitoring.qualite_resultats", mode="append")

    nb_ok = sum(1 for l in lignes if l[5])
    print(f"[qualité] {nom_table} : {nb_ok}/{len(lignes)} attentes respectées (run {run_id})", flush=True)
    for l in lignes:
        etat = "OK " if l[5] else "KO "
        print(f"   {etat} {l[2]}({l[3]}) anomalies={l[7]} ({l[8]:.3f} %)", flush=True)
    if echecs_bloquants:
        raise QualiteBloquanteError(f"{nom_table} : attentes bloquantes en échec : {echecs_bloquants}")
    return {"run_id": run_id, "succes": resultat.success, "nb_attentes": len(lignes), "nb_ok": nb_ok}

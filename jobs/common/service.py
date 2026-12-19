"""
Vue de service de l'architecture Lambda : réconciliation du chemin batch et du chemin temps réel.

Règle : le batch fait foi. Un relevé du temps réel n'est gardé que s'il n'existe pas encore dans le batch
(même station, même carburant, même horodatage). Il comble donc les heures que l'archive quotidienne ne
contient pas encore, puis s'efface dès que le batch l'a rattrapé.

Cette règle est écrite une seule fois ici et utilisée par Gold, par l'entraînement et par la prédiction.
"""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

CLE = ["station_id", "carburant", "maj_ts"]


def fusionner(batch: DataFrame, temps_reel: DataFrame) -> DataFrame:
    """batch ∪ (temps réel absent du batch). Les deux DataFrames doivent avoir les mêmes colonnes."""
    debut = temps_reel.agg(F.min("maj_ts")).first()[0]
    if debut is None:
        return batch
    deja = batch.where(F.col("maj_ts") >= F.lit(debut)).select(*CLE)   # évite de parcourir tout l'historique
    return batch.unionByName(temps_reel.dropDuplicates(CLE).join(deja, CLE, "left_anti").select(*batch.columns))


def bilan_reconciliation(batch: DataFrame, temps_reel: DataFrame, demarrage_flux) -> DataFrame:
    """Une ligne : ce que chaque chemin apporte, et l'accord des prix quand les deux ont le même relevé.
    `batch_seul_depuis_demarrage` : relevés postérieurs au démarrage du flux et jamais vus par lui."""
    debut = temps_reel.agg(F.min("maj_ts")).first()[0]
    b = batch.where(F.col("maj_ts") >= F.lit(debut)).select(*CLE, F.col("prix").alias("prix_batch"))
    t = temps_reel.dropDuplicates(CLE).select(*CLE, F.col("prix").alias("prix_tr"))
    commun = F.col("prix_batch").isNotNull() & F.col("prix_tr").isNotNull()
    return (b.join(t, CLE, "full_outer").agg(
                F.count(F.when(commun, 1)).alias("releves_communs"),
                F.count(F.when(commun & (F.abs(F.col("prix_batch") - F.col("prix_tr")) < 0.0005), 1))
                .alias("communs_meme_prix"),
                F.count(F.when(F.col("prix_batch").isNull(), 1)).alias("ajoutes_par_temps_reel"),
                F.count(F.when(F.col("prix_tr").isNull() & (F.col("maj_ts") >= F.lit(demarrage_flux)), 1))
                .alias("batch_seul_depuis_demarrage"))
            .withColumn("demarrage_flux", F.lit(demarrage_flux))
            .withColumn("calcule_le", F.current_timestamp()))

"""
CHEMIN BATCH — Couche BRONZE : archives annuelles XML (déposées par NiFi dans la landing zone)
→ Delta Lake bronze/prix_historique (1 ligne par relevé de prix, valeurs brutes en texte).

Usage : spark-submit bronze_historique.py [annee ...]     (par défaut : toutes les années présentes)
        spark-submit bronze_historique.py --incremental    (année en cours + années absentes de Bronze)
Chaque année est réécrite de façon atomique (replaceWhere) : relancer le job ne crée pas de doublon.
"""
import datetime
import glob
import os
import sys

from pyspark.sql import functions as F
from pyspark.sql import types as T

from common.config import BRONZE_PRIX_HISTORIQUE, LANDING
from common.spark import delta_exists, get_spark

# Schéma explicite (évite une inférence coûteuse sur ~1 Go de XML)
PDV_SCHEMA = T.StructType([
    T.StructField("_id", T.StringType()),
    T.StructField("_latitude", T.StringType()),
    T.StructField("_longitude", T.StringType()),
    T.StructField("_cp", T.StringType()),
    T.StructField("_pop", T.StringType()),
    T.StructField("adresse", T.StringType()),
    T.StructField("ville", T.StringType()),
    T.StructField("services", T.StructType([T.StructField("service", T.ArrayType(T.StringType()))])),
    T.StructField("prix", T.ArrayType(T.StructType([
        T.StructField("_nom", T.StringType()),
        T.StructField("_id", T.StringType()),
        T.StructField("_maj", T.StringType()),
        T.StructField("_valeur", T.StringType()),
    ]))),
])


def main(annees):
    spark = get_spark("observatoire-bronze-historique", shuffle_partitions=8)
    base = f"{LANDING}/historique"
    disponibles = sorted(d.split("=")[1] for d in os.listdir(base) if d.startswith("annee="))
    if annees == ["--incremental"]:
        deja = set()
        if delta_exists(spark, BRONZE_PRIX_HISTORIQUE):
            deja = {str(r.annee) for r in spark.read.format("delta").load(BRONZE_PRIX_HISTORIQUE)
                    .select("annee").distinct().collect()}
        courante = str(datetime.date.today().year)
        annees = [a for a in disponibles if a == courante or a not in deja]
        print(f"Mode incrémental : années à (re)traiter = {annees}", flush=True)
    elif not annees:
        annees = disponibles
    for annee in annees:
        fichiers = glob.glob(f"{base}/annee={annee}/*.xml")
        if not fichiers:
            print(f"[{annee}] aucun fichier dans la landing zone, ignoré")
            continue
        pdv = (spark.read.format("xml")
               .option("rowTag", "pdv").option("charset", "ISO-8859-1")
               .option("attributePrefix", "_").option("mode", "PERMISSIVE")
               .schema(PDV_SCHEMA).load(fichiers))
        releves = (pdv
                   .select(F.col("_id").alias("station_id"), F.col("_latitude").alias("latitude"),
                           F.col("_longitude").alias("longitude"), F.col("_cp").alias("cp"),
                           F.col("_pop").alias("pop"), "adresse", "ville",
                           F.concat_ws(" | ", "services.service").alias("services"),
                           F.explode_outer("prix").alias("p"))
                   .select("*", F.col("p._nom").alias("carburant"), F.col("p._id").alias("carburant_id"),
                           F.col("p._maj").alias("maj"), F.col("p._valeur").alias("valeur"))
                   .drop("p")
                   .withColumn("annee", F.lit(int(annee)))
                   .withColumn("fichier_source", F.input_file_name())
                   .withColumn("ingestion_ts", F.current_timestamp()))
        (releves.write.format("delta").mode("overwrite")
         .option("replaceWhere", f"annee = {int(annee)}")
         .partitionBy("annee").save(BRONZE_PRIX_HISTORIQUE))
        n = spark.read.format("delta").load(BRONZE_PRIX_HISTORIQUE).where(f"annee = {int(annee)}").count()
        print(f"[{annee}] {n:,} relevés écrits dans Bronze".replace(",", " "), flush=True)
    spark.stop()


if __name__ == "__main__":
    main(sys.argv[1:])

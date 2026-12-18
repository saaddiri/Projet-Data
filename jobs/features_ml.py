"""
Couche GOLD — jeu d'apprentissage du modèle « hausse dans les 24 h » (gold/features_hausse_24h).
Usage : spark-submit features_ml.py [nb_jours]   (par défaut : 180 derniers jours complets)
"""
import sys

from pyspark.sql import functions as F

from common.config import GOLD_DIM_STATION, GOLD_FEATURES_ML, SILVER_PRIX, SILVER_PRIX_TEMPS_REEL
from common.features import construire
from common.spark import delta_exists, get_spark


def evenements(spark):
    cols = ["station_id", "carburant", "prix", "maj_ts"]
    ev = spark.read.format("delta").load(SILVER_PRIX).select(*cols)
    if delta_exists(spark, SILVER_PRIX_TEMPS_REEL):
        ev = ev.unionByName(spark.read.format("delta").load(SILVER_PRIX_TEMPS_REEL).select(*cols))
    return ev.dropDuplicates(["station_id", "carburant", "maj_ts"])


def main(nb_jours: int):
    spark = get_spark("observatoire-features-ml", shuffle_partitions=24)
    ev = evenements(spark)
    dernier = ev.agg(F.max("maj_ts")).first()[0]
    # la cible d'une photo nécessite 24 h de recul : la dernière photo utilisable est J-2
    fin = (dernier.date() if dernier else None)
    import datetime as dt
    date_fin = (fin - dt.timedelta(days=2)).isoformat()
    date_debut = (fin - dt.timedelta(days=nb_jours + 1)).isoformat()
    print(f"Photos quotidiennes à 12 h du {date_debut} au {date_fin}", flush=True)
    stations = spark.read.format("delta").load(GOLD_DIM_STATION)
    feats = construire(ev, stations, date_debut, date_fin, heure=12, avec_cible=True)
    (feats.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
     .partitionBy("carburant").save(GOLD_FEATURES_ML))
    res = spark.read.format("delta").load(GOLD_FEATURES_ML)
    stats = res.agg(F.count("*").alias("n"), F.avg("hausse_24h").alias("taux")).first()
    print(f"Jeu d'apprentissage : {stats.n:,} lignes, taux de hausse à 24 h = {stats.taux:.1%}".replace(",", " "))
    res.groupBy("carburant").agg(F.count("*").alias("n"), F.round(F.avg("hausse_24h"), 3).alias("taux")).show()
    spark.stop()


if __name__ == "__main__":
    main(int(sys.argv[1]) if len(sys.argv) > 1 else 180)

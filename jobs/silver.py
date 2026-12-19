"""
CHEMIN BATCH — Couche SILVER : nettoyage, typage, dédoublonnage et contrôle qualité.

Bronze bronze/prix_historique
  → contrôle qualité « entrée » (Great Expectations, seuils tolérants : mesure les anomalies)
  → rejet des lignes invalides vers silver/quarantaine_prix (avec le motif)
  → dédoublonnage (station, carburant, horodatage)
  → silver/prix              (partitionné par année)
  → contrôle qualité « sortie » (Great Expectations, bloquant)
  → silver/stations          (référentiel des stations enrichi département / région)

Usage : spark-submit silver.py [annee ...]   (par défaut : toutes les années de Bronze)
        spark-submit silver.py --incremental   (année en cours + années absentes de Silver)
"""
import datetime
import sys

import great_expectations as gx
from delta.tables import DeltaTable
from pyspark import StorageLevel
from pyspark.sql import Window
from pyspark.sql import functions as F

from common.config import (BRONZE_PRIX_HISTORIQUE, CARBURANTS, LAKEHOUSE, PRIX_MAX, PRIX_MIN,
                           SILVER_PRIX, SILVER_QUARANTAINE, SILVER_STATIONS)
from common.departements import code_departement_sql, ref_rows
from common.quality import valider
from common.spark import delta_exists, get_spark

SILVER_PRIX_ACTUELS_RT = f"{LAKEHOUSE}/silver/prix_actuels_rt"
LIBELLES = list(CARBURANTS.values())


def typer(bronze):
    valeur = F.col("valeur").cast("double")
    return bronze.select(
        F.col("station_id").cast("long").alias("station_id"),
        F.trim("carburant").alias("carburant"),
        F.col("carburant_id").cast("int").alias("carburant_id"),
        # anciens formats : prix en millièmes d'euro (ex. 1706 = 1,706 €)
        F.when(valeur > 100, valeur / 1000).otherwise(valeur).alias("prix"),
        F.coalesce(F.to_timestamp("maj", "yyyy-MM-dd'T'HH:mm:ss"),
                   F.to_timestamp("maj", "yyyy-MM-dd HH:mm:ss")).alias("maj_ts"),
        "annee", "cp", "ville", "adresse",
        (F.col("latitude").cast("double") / 100000).alias("latitude"),
        (F.col("longitude").cast("double") / 100000).alias("longitude"),
        "pop", "services")


def main(annees):
    spark = get_spark("observatoire-silver", shuffle_partitions=16)
    bronze = spark.read.format("delta").load(BRONZE_PRIX_HISTORIQUE)
    if annees == ["--incremental"]:
        dispo = {r.annee for r in bronze.select("annee").distinct().collect()}
        deja = set()
        if delta_exists(spark, SILVER_PRIX):
            deja = {r.annee for r in spark.read.format("delta").load(SILVER_PRIX).select("annee").distinct().collect()}
        courante = datetime.date.today().year
        annees = sorted(a for a in dispo if a == courante or a not in deja)
        print(f"Mode incrémental : années à (re)traiter = {annees}", flush=True)
    if annees:
        bronze = bronze.where(F.col("annee").isin([int(a) for a in annees]))
    else:
        annees = [r.annee for r in bronze.select("annee").distinct().collect()]
    print(f"Années traitées : {sorted(annees)}", flush=True)

    typed = typer(bronze).where(F.col("carburant").isNotNull()).persist(StorageLevel.MEMORY_AND_DISK)

    # ---- 1. Qualité en entrée : mesure (non bloquante) des anomalies de la source
    valider(spark, typed, "bronze_prix_historique", [
        gx.expectations.ExpectColumnValuesToNotBeNull(column="station_id"),
        gx.expectations.ExpectColumnValuesToNotBeNull(column="maj_ts", mostly=0.999),
        gx.expectations.ExpectColumnValuesToNotBeNull(column="prix", mostly=0.999),
        gx.expectations.ExpectColumnValuesToBeBetween(column="prix", min_value=PRIX_MIN, max_value=PRIX_MAX,
                                                      mostly=0.995),
        gx.expectations.ExpectColumnValuesToBeInSet(column="carburant", value_set=LIBELLES),
        gx.expectations.ExpectColumnValuesToMatchRegex(column="cp", regex=r"^\d{5}$", mostly=0.999),
        gx.expectations.ExpectColumnValuesToBeBetween(column="latitude", min_value=41.0, max_value=51.5,
                                                      mostly=0.99),
        gx.expectations.ExpectColumnValuesToBeBetween(column="longitude", min_value=-5.5, max_value=10.0,
                                                      mostly=0.99),
    ], bloquantes=("expect_column_values_to_not_be_null",))

    # ---- 2. Règles de nettoyage + quarantaine
    motif = (F.when(F.col("station_id").isNull(), "station_absente")
             .when(F.col("maj_ts").isNull(), "date_invalide")
             .when(F.col("prix").isNull(), "prix_absent")
             .when(~F.col("prix").between(PRIX_MIN, PRIX_MAX), "prix_hors_bornes")
             .when(~F.col("carburant").isin(LIBELLES), "carburant_inconnu")
             .when(F.col("maj_ts") > F.current_timestamp() + F.expr("INTERVAL 1 DAY"), "date_future"))
    marque = typed.withColumn("motif", motif)
    quarantaine = marque.where(F.col("motif").isNotNull())
    # relance sans doublon : on retire d'abord les rejets déjà enregistrés pour ces années
    if delta_exists(spark, SILVER_QUARANTAINE):
        DeltaTable.forPath(spark, SILVER_QUARANTAINE).delete(
            (F.col("source") == "historique") &
            (F.col("maj_ts").isNull() | F.year("maj_ts").isin([int(a) for a in annees])))
    (quarantaine.select("station_id", "carburant", "prix", "maj_ts", "motif",
                        F.lit("historique").alias("source"), F.current_timestamp().alias("detecte_le"))
     .write.format("delta").mode("append").save(SILVER_QUARANTAINE))

    w = Window.partitionBy("station_id", "carburant", "maj_ts").orderBy(F.col("prix").desc())
    propre = (marque.where(F.col("motif").isNull())
              .withColumn("rn", F.row_number().over(w)).where("rn = 1")
              .select("station_id", "carburant", "carburant_id", "prix", "maj_ts",
                      F.to_date("maj_ts").alias("date_maj"), "annee",
                      F.lit("historique").alias("source"), F.current_timestamp().alias("ingestion_ts")))

    liste = ",".join(str(int(a)) for a in annees)
    (propre.write.format("delta").mode("overwrite")
     .option("replaceWhere", f"annee IN ({liste})")
     .partitionBy("annee").save(SILVER_PRIX))

    # ---- 3. Qualité en sortie : bloquante
    silver = spark.read.format("delta").load(SILVER_PRIX).where(F.col("annee").isin([int(a) for a in annees]))
    valider(spark, silver, "silver_prix", [
        gx.expectations.ExpectColumnValuesToNotBeNull(column="station_id"),
        gx.expectations.ExpectColumnValuesToNotBeNull(column="maj_ts"),
        gx.expectations.ExpectColumnValuesToBeBetween(column="prix", min_value=PRIX_MIN, max_value=PRIX_MAX),
        gx.expectations.ExpectColumnValuesToBeInSet(column="carburant", value_set=LIBELLES),
        gx.expectations.ExpectCompoundColumnsToBeUnique(column_list=["station_id", "carburant", "maj_ts"]),
        gx.expectations.ExpectTableRowCountToBeBetween(min_value=100000),
    ], bloquantes=("expect_column_values_to_not_be_null", "expect_column_values_to_be_between",
                   "expect_compound_columns_to_be_unique", "expect_table_row_count_to_be_between"))

    # ---- 4. Référentiel des stations (dernière information connue par station)
    ws = Window.partitionBy("station_id").orderBy(F.col("annee").desc(), F.col("maj_ts").desc_nulls_last())
    toutes = typer(spark.read.format("delta").load(BRONZE_PRIX_HISTORIQUE))
    stations = (toutes.where(F.col("station_id").isNotNull())
                .groupBy("station_id").agg(F.min("maj_ts").alias("premiere_maj"), F.max("maj_ts").alias("derniere_maj"))
                .join(toutes.withColumn("rn", F.row_number().over(ws)).where("rn = 1")
                      .select("station_id", "cp", "ville", "adresse", "latitude", "longitude", "pop", "services"),
                      "station_id")
                .withColumn("code_departement", F.expr(code_departement_sql("cp"))))
    ref = spark.createDataFrame(ref_rows(), "code_departement string, departement string, "
                                            "code_region string, region string")
    stations = stations.join(F.broadcast(ref), "code_departement", "left")
    if delta_exists(spark, SILVER_PRIX_ACTUELS_RT):  # infos plus récentes issues du temps réel
        rt = (spark.read.format("delta").load(SILVER_PRIX_ACTUELS_RT)
              .groupBy("station_id").agg(F.first("ville").alias("ville_rt"),
                                         F.first("automate_24_24").alias("automate_24_24"),
                                         F.first("services").alias("services_rt")))
        stations = (stations.join(rt, "station_id", "left")
                    .withColumn("ville", F.coalesce("ville_rt", "ville"))
                    .withColumn("services", F.coalesce("services_rt", "services"))
                    .drop("ville_rt", "services_rt"))
    else:
        stations = stations.withColumn("automate_24_24", F.lit(None).cast("boolean"))
    stations = (stations
                .withColumn("ville", F.initcap(F.trim("ville")))
                .withColumn("type_route", F.when(F.col("pop") == "A", "Autoroute").otherwise("Route"))
                .withColumn("active", F.col("derniere_maj") >= F.expr("current_timestamp() - INTERVAL 30 DAYS")))
    stations.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(SILVER_STATIONS)
    valider(spark, spark.read.format("delta").load(SILVER_STATIONS), "silver_stations", [
        gx.expectations.ExpectColumnValuesToBeUnique(column="station_id"),
        gx.expectations.ExpectColumnValuesToNotBeNull(column="code_departement"),
        gx.expectations.ExpectColumnValuesToNotBeNull(column="region", mostly=0.99),
    ], bloquantes=("expect_column_values_to_be_unique",))

    print(f"Silver : {silver.count():,} prix, {stations.count():,} stations".replace(",", " "), flush=True)
    spark.stop()


if __name__ == "__main__":
    main(sys.argv[1:])

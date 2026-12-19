"""
CHEMIN TEMPS RÉEL (speed layer de l'architecture Lambda) — Spark Structured Streaming

Kafka (topic prix-carburants-temps-reel, 1 message JSON par station, publié par NiFi toutes les 10 min)
  → Bronze  : bronze/prix_temps_reel          (message brut + métadonnées Kafka, append idempotent)
  → Silver  : silver/prix_temps_reel          (1 ligne par station × carburant × date de mise à jour, MERGE)
              silver/prix_actuels_rt          (dernier prix connu par station × carburant, MERGE)
              silver/quarantaine_prix         (prix hors bornes, rejetés)
  → Service : PostgreSQL dwh  rt.prix_actuels, rt.changements_prix, rt.prix_moyens_national,
                              monitoring.streaming_batches   (lus par Grafana)

Remarque : l'API indique « +00:00 » mais l'horodatage est en réalité l'heure légale de Paris
(identique au flux XML brut) ; il est donc interprété en Europe/Paris.
"""
import time

import great_expectations as gx
from delta.tables import DeltaTable
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

from common.config import (BRONZE_PRIX_TEMPS_REEL, CHECKPOINTS, KAFKA_BOOTSTRAP, KAFKA_TOPIC,
                           LAKEHOUSE, PRIX_MAX, PRIX_MIN, SILVER_PRIX_TEMPS_REEL, SILVER_QUARANTAINE)
from common.quality import valider
from common.spark import delta_exists, get_spark, read_dwh, write_dwh

SILVER_PRIX_ACTUELS_RT = f"{LAKEHOUSE}/silver/prix_actuels_rt"
FUELS = {"gazole": ("Gazole", 1), "sp95": ("SP95", 2), "e85": ("E85", 3),
         "gplc": ("GPLc", 4), "e10": ("E10", 5), "sp98": ("SP98", 6)}

fields = [T.StructField("id", T.LongType())]
fields += [T.StructField(c, T.StringType()) for c in (
    "latitude", "longitude", "cp", "pop", "adresse", "ville", "departement", "code_departement",
    "region", "code_region", "horaires_automate_24_24",
    "carburants_rupture_temporaire", "carburants_rupture_definitive")]
fields.append(T.StructField("services_service", T.ArrayType(T.StringType())))
for f in FUELS:
    fields += [T.StructField(f"{f}_prix", T.DoubleType()), T.StructField(f"{f}_maj", T.StringType())]
SCHEMA = T.StructType(fields)

spark = get_spark("observatoire-streaming-temps-reel", shuffle_partitions=4)


def parse(batch: DataFrame) -> DataFrame:
    """Message JSON station → 1 ligne par carburant proposé."""
    s = batch.select(F.from_json("payload_json", SCHEMA).alias("s"), "kafka_ts").select("s.*", "kafka_ts")
    fuels = F.array(*[
        F.struct(F.lit(lbl).alias("carburant"), F.lit(fid).alias("carburant_id"),
                 F.col(f"{f}_prix").alias("prix"), F.col(f"{f}_maj").alias("maj_raw"))
        for f, (lbl, fid) in FUELS.items()])
    return (s.select(
                F.col("id").alias("station_id"), "kafka_ts", "adresse", "ville", "cp",
                "code_departement", "departement", "code_region", "region",
                (F.col("latitude").cast("double") / 100000).alias("latitude"),
                (F.col("longitude").cast("double") / 100000).alias("longitude"),
                "pop", (F.col("horaires_automate_24_24") == "Oui").alias("automate_24_24"),
                F.concat_ws(" | ", "services_service").alias("services"),
                F.col("carburants_rupture_temporaire").alias("ruptures_temporaires"),
                F.explode(fuels).alias("p"))
            .select("*", "p.*").drop("p")
            .where(F.col("prix").isNotNull() & F.col("maj_raw").isNotNull())
            .withColumn("maj_ts", F.to_timestamp(F.substring("maj_raw", 1, 19), "yyyy-MM-dd'T'HH:mm:ss"))
            .drop("maj_raw"))


def controler_entree(rows: DataFrame) -> None:
    """Great Expectations à l'entrée de Silver, mêmes règles que le chemin batch (bornes de common/config).
    Mesure non bloquante : arrêter le flux ferait perdre la fraîcheur ; les prix hors bornes sont de toute
    façon isolés en quarantaine juste après, et une panne du contrôle ne doit pas couper le temps réel."""
    try:
        valider(spark, rows, "bronze_prix_temps_reel", [
            gx.expectations.ExpectColumnValuesToNotBeNull(column="station_id"),
            gx.expectations.ExpectColumnValuesToNotBeNull(column="maj_ts", mostly=0.999),
            gx.expectations.ExpectColumnValuesToBeBetween(column="prix", min_value=PRIX_MIN, max_value=PRIX_MAX,
                                                          mostly=0.995),
            gx.expectations.ExpectColumnValuesToBeInSet(column="carburant",
                                                        value_set=[lbl for lbl, _ in FUELS.values()]),
            gx.expectations.ExpectColumnValuesToMatchRegex(column="cp", regex=r"^\d{5}$", mostly=0.999),
        ])
    except Exception as e:  # noqa: BLE001
        print(f"[qualité] contrôle du flux impossible : {e.__class__.__name__}: {e}", flush=True)


def process_batch(batch: DataFrame, batch_id: int) -> None:
    t0 = time.time()
    batch = batch.persist()
    nb_messages = batch.count()
    if nb_messages == 0:
        batch.unpersist()
        return

    # 1. BRONZE : message brut, écriture idempotente (rejeu du même batch_id sans doublon)
    (batch.write.format("delta").mode("append")
     .option("txnAppId", "streaming-bronze").option("txnVersion", batch_id)
     .partitionBy("date_ingestion").save(BRONZE_PRIX_TEMPS_REEL))

    # 2. Parsing + contrôle des bornes (les rejets vont en quarantaine)
    rows = parse(batch).persist()
    controler_entree(rows)
    invalides = rows.where(~F.col("prix").between(PRIX_MIN, PRIX_MAX))
    nb_quarantaine = invalides.count()
    if nb_quarantaine:
        (invalides.select("station_id", "carburant", "prix", "maj_ts",
                          F.lit("prix_hors_bornes").alias("motif"), F.lit("temps_reel").alias("source"),
                          F.current_timestamp().alias("detecte_le"))
         .write.format("delta").mode("append").save(SILVER_QUARANTAINE))
    w = Window.partitionBy("station_id", "carburant").orderBy(F.col("maj_ts").desc(), F.col("kafka_ts").desc())
    valides = (rows.where(F.col("prix").between(PRIX_MIN, PRIX_MAX))
               .withColumn("rn", F.row_number().over(w)).where("rn = 1").drop("rn")
               .withColumn("updated_at", F.current_timestamp()))

    # 3. Détection des changements de prix (avant mise à jour de l'état courant)
    nb_changements = 0
    if delta_exists(spark, SILVER_PRIX_ACTUELS_RT):
        anciens = spark.read.format("delta").load(SILVER_PRIX_ACTUELS_RT).select(
            "station_id", "carburant", F.col("prix").alias("ancien_prix"), F.col("maj_ts").alias("ancien_maj_ts"))
        changements = (valides.join(anciens, ["station_id", "carburant"])
                       .where((F.col("maj_ts") > F.col("ancien_maj_ts")) & (F.col("prix") != F.col("ancien_prix")))
                       .select("station_id", "carburant", "ville", "code_departement", "departement",
                               "ancien_prix", F.col("prix").alias("nouveau_prix"),
                               F.round(F.col("prix") - F.col("ancien_prix"), 3).alias("variation"),
                               F.when(F.col("prix") > F.col("ancien_prix"), "hausse").otherwise("baisse").alias("sens"),
                               "maj_ts", F.current_timestamp().alias("detecte_le")))
        # Rejeu d'un micro-batch interrompu (redémarrage) : ne pas republier les changements déjà écrits
        if read_dwh(spark, "SELECT to_regclass('rt.changements_prix')::text AS t").first().t:
            deja = read_dwh(spark, "SELECT station_id, carburant, maj_ts FROM rt.changements_prix "
                                   "WHERE detecte_le > localtimestamp - interval '2 days'")
            changements = changements.join(deja, ["station_id", "carburant", "maj_ts"], "left_anti")
        changements = changements.persist()
        nb_changements = changements.count()
        if nb_changements:
            write_dwh(changements, "rt.changements_prix", mode="append")
        changements.unpersist()

    # 4. SILVER historique temps réel : 1 ligne par (station, carburant, maj_ts)
    hist = valides.select("station_id", "carburant", "carburant_id", "prix", "maj_ts",
                          F.to_date("maj_ts").alias("date_maj"), F.lit("temps_reel").alias("source"),
                          F.col("updated_at").alias("ingestion_ts"))
    if delta_exists(spark, SILVER_PRIX_TEMPS_REEL):
        (DeltaTable.forPath(spark, SILVER_PRIX_TEMPS_REEL).alias("t")
         .merge(hist.alias("s"), "t.station_id = s.station_id AND t.carburant = s.carburant AND t.maj_ts = s.maj_ts")
         .whenNotMatchedInsertAll().execute())
    else:
        hist.write.format("delta").partitionBy("date_maj").save(SILVER_PRIX_TEMPS_REEL)

    # 5. SILVER état courant : dernier prix par station × carburant
    if delta_exists(spark, SILVER_PRIX_ACTUELS_RT):
        (DeltaTable.forPath(spark, SILVER_PRIX_ACTUELS_RT).alias("t")
         .merge(valides.alias("s"), "t.station_id = s.station_id AND t.carburant = s.carburant")
         .whenMatchedUpdateAll(condition="s.maj_ts >= t.maj_ts")
         .whenNotMatchedInsertAll().execute())
    else:
        valides.write.format("delta").save(SILVER_PRIX_ACTUELS_RT)

    # 6. Couche de service PostgreSQL (Grafana)
    actuels = spark.read.format("delta").load(SILVER_PRIX_ACTUELS_RT).persist()
    write_dwh(actuels.drop("kafka_ts"), "rt.prix_actuels", mode="overwrite")
    recents = actuels.where(F.col("maj_ts") >= F.expr("current_timestamp() - INTERVAL 7 DAYS"))
    moyennes = (recents.groupBy("carburant")
                .agg(F.round(F.avg("prix"), 4).alias("prix_moyen"), F.min("prix").alias("prix_min"),
                     F.max("prix").alias("prix_max"), F.countDistinct("station_id").alias("nb_stations"))
                .withColumn("mesure_ts", F.current_timestamp()))
    write_dwh(moyennes, "rt.prix_moyens_national", mode="append")

    latence = batch.select(F.avg(F.unix_timestamp(F.current_timestamp()) - F.unix_timestamp("kafka_ts"))).first()[0]
    metrics = spark.createDataFrame(
        [(batch_id, nb_messages, rows.count(), nb_changements, nb_quarantaine,
          float(latence or 0), round(time.time() - t0, 2))],
        "batch_id long, nb_messages long, nb_prix long, nb_changements long, nb_quarantaine long, "
        "latence_kafka_s double, duree_traitement_s double"
    ).withColumn("traite_le", F.current_timestamp())
    write_dwh(metrics, "monitoring.streaming_batches", mode="append")

    print(f"[batch {batch_id}] {nb_messages} messages, {nb_changements} changements de prix, "
          f"{nb_quarantaine} en quarantaine, {time.time() - t0:.1f}s", flush=True)
    for df in (actuels, rows, batch):
        df.unpersist()


def main() -> None:
    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
           .option("subscribe", KAFKA_TOPIC)
           .option("startingOffsets", "earliest")
           .option("failOnDataLoss", "false")
           .option("maxOffsetsPerTrigger", 60000)
           .load())

    bronze = raw.select(
        F.col("key").cast("string").alias("kafka_key"),
        F.col("value").cast("string").alias("payload_json"),
        "topic", "partition", "offset",
        F.col("timestamp").alias("kafka_ts"),
        F.current_timestamp().alias("ingestion_ts"),
        F.to_date("timestamp").alias("date_ingestion"))

    query = (bronze.writeStream.foreachBatch(process_batch)
             .option("checkpointLocation", f"{CHECKPOINTS}/streaming_temps_reel")
             .trigger(processingTime="30 seconds")
             .queryName("prix_temps_reel")
             .start())
    print("Streaming démarré : Kafka → Bronze → Silver → PostgreSQL", flush=True)
    query.awaitTermination()


if __name__ == "__main__":
    main()

"""
Couche GOLD — modèle analytique (étoile) + cube Spark SQL + couche de service.

Vue de service Lambda : prix = silver/prix (batch) ∪ silver/prix_temps_reel (speed), dédoublonnés.

Tables Delta produites (gold/…) :
  dim_station, dim_carburant, dim_temps       dimensions
  fait_prix_jour                              fait : station × carburant × jour (moyenne, min, max, ouverture, clôture)
  cube_prix                                   CUBE(région, département, carburant) × ROLLUP(année, mois)
  prix_actuels                                dernier prix par station × carburant + classements (besoin B1)
  evolution_nationale_jour, prix_jour_departement   agrégats pour les tableaux de bord
Publication dans PostgreSQL (schéma gold) pour Superset.
"""
from pyspark import StorageLevel
from pyspark.sql import functions as F

from common.config import (CARBURANTS, GOLD, GOLD_CUBE_PRIX, GOLD_DIM_CARBURANT, GOLD_DIM_STATION,
                           GOLD_DIM_TEMPS, GOLD_FAIT_PRIX_JOUR, GOLD_PRIX_ACTUELS, SILVER_PRIX,
                           SILVER_PRIX_TEMPS_REEL, SILVER_STATIONS)
from common.spark import delta_exists, get_spark, write_dwh

TYPES = {"Gazole": "Diesel", "SP95": "Essence", "SP98": "Essence", "E10": "Essence (10 % éthanol)",
         "E85": "Superéthanol", "GPLc": "Gaz de pétrole liquéfié"}


def save(df, path, partition=None):
    w = df.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
    if partition:
        w = w.partitionBy(partition)
    w.save(path)
    return df.sparkSession.read.format("delta").load(path)


def main():
    spark = get_spark("observatoire-gold", shuffle_partitions=16)
    cols = ["station_id", "carburant", "carburant_id", "prix", "maj_ts", "source"]
    prix = spark.read.format("delta").load(SILVER_PRIX).select(*cols)
    if delta_exists(spark, SILVER_PRIX_TEMPS_REEL):
        prix = prix.unionByName(spark.read.format("delta").load(SILVER_PRIX_TEMPS_REEL).select(*cols))
    prix = (prix.dropDuplicates(["station_id", "carburant", "maj_ts"])
            .withColumn("date_maj", F.to_date("maj_ts"))
            .persist(StorageLevel.MEMORY_AND_DISK))
    prix.createOrReplaceTempView("prix")

    # ---------------- dimensions
    dim_carburant = spark.createDataFrame(
        [(i, c, TYPES[c]) for i, c in CARBURANTS.items()], "carburant_id int, carburant string, type_carburant string")
    dim_carburant = save(dim_carburant, GOLD_DIM_CARBURANT)

    dim_station = save(spark.read.format("delta").load(SILVER_STATIONS).select(
        "station_id", "adresse", "ville", "cp", "code_departement", "departement", "code_region", "region",
        "latitude", "longitude", "type_route", "automate_24_24", "services", "premiere_maj", "derniere_maj",
        "active"), GOLD_DIM_STATION)
    dim_station.createOrReplaceTempView("dim_station")

    dim_temps = save(spark.sql("""
        SELECT d AS date, year(d) AS annee, quarter(d) AS trimestre, month(d) AS mois,
               date_format(d, 'yyyy-MM') AS annee_mois, date_format(d, 'MMMM') AS nom_mois,
               weekofyear(d) AS semaine, dayofweek(d) AS jour_semaine_us,
               (CASE WHEN dayofweek(d) = 1 THEN 7 ELSE dayofweek(d) - 1 END) AS jour_semaine,
               date_format(d, 'EEEE') AS nom_jour, dayofweek(d) IN (1, 7) AS est_weekend
        FROM (SELECT explode(sequence(DATE'2024-01-01', current_date())) AS d)
    """).drop("jour_semaine_us"), GOLD_DIM_TEMPS)
    dim_temps.createOrReplaceTempView("dim_temps")

    # ---------------- fait : prix par station, carburant et jour
    fait = save(spark.sql("""
        SELECT station_id, carburant, date_maj AS date, year(date_maj) AS annee,
               ROUND(AVG(prix), 4)        AS prix_moyen,
               MIN(prix)                  AS prix_min,
               MAX(prix)                  AS prix_max,
               min_by(prix, maj_ts)       AS prix_ouverture,
               max_by(prix, maj_ts)       AS prix_cloture,
               COUNT(*)                   AS nb_releves
        FROM prix GROUP BY station_id, carburant, date_maj
    """), GOLD_FAIT_PRIX_JOUR, partition="annee")
    fait.createOrReplaceTempView("fait_prix_jour")

    # ---------------- CUBE analytique (Spark SQL)
    cube = save(spark.sql("""
        SELECT s.region, s.departement, f.carburant, t.annee, t.annee_mois,
               ROUND(AVG(f.prix_moyen), 4)              AS prix_moyen,
               MIN(f.prix_min)                          AS prix_min,
               MAX(f.prix_max)                          AS prix_max,
               SUM(f.nb_releves)                        AS nb_releves,
               approx_count_distinct(f.station_id)      AS nb_stations,
               GROUPING(s.region) AS g_region, GROUPING(s.departement) AS g_departement,
               GROUPING(f.carburant) AS g_carburant, GROUPING(t.annee) AS g_annee,
               GROUPING(t.annee_mois) AS g_mois
        FROM fait_prix_jour f
        JOIN dim_station s ON f.station_id = s.station_id
        JOIN dim_temps   t ON f.date = t.date
        GROUP BY CUBE(s.region, s.departement, f.carburant), ROLLUP(t.annee, t.annee_mois)
    """).withColumn("niveau", F.concat_ws(
        " × ",
        F.when(F.col("g_region") == 0, F.lit("région")), F.when(F.col("g_departement") == 0, F.lit("département")),
        F.when(F.col("g_carburant") == 0, F.lit("carburant")), F.when(F.col("g_mois") == 0, F.lit("mois"))
        .when(F.col("g_annee") == 0, F.lit("année")))), GOLD_CUBE_PRIX)

    # ---------------- prix actuels (besoin B1 : où faire le plein maintenant ?)
    spark.sql("""
        WITH dernier AS (
          SELECT station_id, carburant, max_by(prix, maj_ts) AS prix, MAX(maj_ts) AS maj_ts,
                 max_by(source, maj_ts) AS source
          FROM prix GROUP BY station_id, carburant)
        SELECT d.*, s.adresse, s.ville, s.cp, s.code_departement, s.departement, s.region,
               s.latitude, s.longitude, s.type_route, s.automate_24_24,
               d.maj_ts >= current_timestamp() - INTERVAL 7 DAYS AS est_recent
        FROM dernier d JOIN dim_station s ON d.station_id = s.station_id
    """).createOrReplaceTempView("a")
    actuels = save(spark.sql("""
        SELECT a.*,
          CASE WHEN est_recent THEN RANK() OVER (PARTITION BY code_departement, carburant, est_recent ORDER BY prix) END
               AS rang_departement,
          CASE WHEN est_recent THEN RANK() OVER (PARTITION BY carburant, est_recent ORDER BY prix) END AS rang_national,
          ROUND(AVG(prix) OVER (PARTITION BY code_departement, carburant, est_recent), 4) AS prix_moyen_departement,
          ROUND(prix - AVG(prix) OVER (PARTITION BY code_departement, carburant, est_recent), 4) AS ecart_moyenne_departement,
          current_timestamp() AS calcule_le
        FROM a
    """), GOLD_PRIX_ACTUELS)

    # ---------------- agrégats pour les tableaux de bord
    evol = save(spark.sql("""
        SELECT date, carburant, ROUND(AVG(prix_moyen), 4) AS prix_moyen, MIN(prix_min) AS prix_min,
               MAX(prix_max) AS prix_max, COUNT(DISTINCT station_id) AS nb_stations, SUM(nb_releves) AS nb_releves
        FROM fait_prix_jour GROUP BY date, carburant
    """), f"{GOLD}/evolution_nationale_jour")
    dept_jour = save(spark.sql("""
        SELECT f.date, s.code_departement, s.departement, s.region, f.carburant,
               ROUND(AVG(f.prix_moyen), 4) AS prix_moyen, MIN(f.prix_min) AS prix_min,
               MAX(f.prix_max) AS prix_max, COUNT(DISTINCT f.station_id) AS nb_stations
        FROM fait_prix_jour f JOIN dim_station s ON f.station_id = s.station_id
        GROUP BY f.date, s.code_departement, s.departement, s.region, f.carburant
    """), f"{GOLD}/prix_jour_departement")

    # ---------------- publication dans l'entrepôt de service (PostgreSQL, schéma gold)
    for df, table in [(dim_station, "gold.dim_station"), (dim_carburant, "gold.dim_carburant"),
                      (dim_temps, "gold.dim_temps"), (cube, "gold.cube_prix"),
                      (actuels, "gold.prix_actuels"), (evol, "gold.evolution_nationale_jour"),
                      (dept_jour, "gold.prix_jour_departement")]:
        write_dwh(df, table)
        print(f"  publié {table:32} {df.count():>10,} lignes".replace(",", " "), flush=True)
    print(f"Gold : fait_prix_jour = {fait.count():,} lignes".replace(",", " "), flush=True)
    spark.stop()


if __name__ == "__main__":
    main()

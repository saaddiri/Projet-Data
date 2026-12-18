"""
Construction des variables (features) du modèle « hausse du prix dans les 24 heures ».

Principe : on prend une « photo » (snapshot) de chaque station × carburant chaque jour à une heure H.
  - prix courant = dernier prix connu à l'instant t (jointure « as-of », réalisée en éclatant
    chaque intervalle de validité d'un prix sur les jours qu'il couvre) ;
  - cible  hausse_24h = 1 si un prix strictement supérieur apparaît dans ]t ; t + 24 h] ;
  - variables : uniquement des informations connues à l'instant t (pas de fuite de données).
"""
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

CARBURANTS_ML = ["Gazole", "E10", "SP98", "SP95"]
MAX_ANCIENNETE_J = 15          # au-delà, la station est considérée inactive pour ce carburant
SEUIL_HAUSSE = 0.0005          # 0,05 centime : en dessous, ce n'est pas une hausse
PRECHAUFFAGE_J = 31            # jours de photos calculés AVANT la période demandée, puis écartés :
                               # les fenêtres glissantes (7 j, 30 j, tendances) voient ainsi le même
                               # historique à l'entraînement (180 jours) et en production (1 jour)

FEATURES_NUM = [
    "prix", "variation_derniere", "heures_depuis_maj", "nb_changements_7j", "nb_hausses_7j",
    "nb_hausses_30j", "ecart_moyenne_7j", "ecart_moyenne_dept", "rang_pct_dept", "ecart_moyenne_nat",
    "tendance_nat_7j", "tendance_dept_3j", "pct_hausses_dept_24h", "pct_hausses_nat_24h",
    "jour_semaine", "est_autoroute",
]


def _jour(col):
    return F.datediff(col, F.lit("2024-01-01"))


def construire(evenements: DataFrame, stations: DataFrame, date_debut: str, date_fin: str,
               heure: int = 12, avec_cible: bool = True) -> DataFrame:
    """
    evenements : station_id, carburant, prix, maj_ts   (tous les relevés de prix)
    stations   : station_id, code_departement, type_route
    """
    snap = lambda d: F.expr(f"cast({d} as timestamp) + INTERVAL {heure} HOURS")  # noqa: E731
    debut_demande = date_debut
    date_debut = F.date_sub(F.lit(date_debut), PRECHAUFFAGE_J)
    w = Window.partitionBy("station_id", "carburant").orderBy("maj_ts")
    ev = (evenements.where(F.col("carburant").isin(CARBURANTS_ML))
          .where(F.col("maj_ts") >= F.date_sub(date_debut, MAX_ANCIENNETE_J))
          .withColumn("prix_prec", F.lag("prix").over(w))
          .withColumn("suivant_ts", F.lead("maj_ts").over(w))
          .withColumn("est_hausse", (F.col("prix") > F.col("prix_prec") + SEUIL_HAUSSE).cast("int"))
          .withColumn("d_maj", F.to_date("maj_ts"))
          # jour de la première photo où ce relevé est connu
          .withColumn("d_connu", F.when(F.col("maj_ts") <= snap("d_maj"), F.col("d_maj"))
                      .otherwise(F.date_add("d_maj", 1)))
          .persist())

    # ---------- 1. grille des photos (jointure as-of par éclatement des intervalles)
    fin_ts = F.least(F.coalesce("suivant_ts", F.current_timestamp()),
                     F.col("maj_ts") + F.expr(f"INTERVAL {MAX_ANCIENNETE_J} DAYS"))
    grille = (ev.withColumn("fin_ts", fin_ts).withColumn("d_fin", F.to_date("fin_ts"))
              .withColumn("dernier_j", F.when(snap("d_fin") < F.col("fin_ts"), F.col("d_fin"))
                          .otherwise(F.date_sub("d_fin", 1)))
              .withColumn("premier_j", F.greatest("d_connu", date_debut))
              .withColumn("dernier_j", F.least("dernier_j", F.lit(date_fin).cast("date")))
              .where(F.col("premier_j") <= F.col("dernier_j"))
              .withColumn("date", F.explode(F.sequence("premier_j", "dernier_j")))
              .withColumn("snap_ts", snap("date"))
              .select("station_id", "carburant", "date", "snap_ts", "prix", "maj_ts",
                      F.round(F.col("prix") - F.coalesce("prix_prec", "prix"), 4).alias("variation_derniere"),
                      ((F.unix_timestamp("snap_ts") - F.unix_timestamp("maj_ts")) / 3600).alias("heures_depuis_maj")))

    # ---------- 2. cible : prix max publié dans ]t ; t+24h]
    if avec_cible:
        d_photo_prec = F.when(F.col("maj_ts") > snap("d_maj"), F.col("d_maj")).otherwise(F.date_sub("d_maj", 1))
        futur = (ev.withColumn("date", d_photo_prec)
                 .groupBy("station_id", "carburant", "date").agg(F.max("prix").alias("prix_max_24h")))
        grille = (grille.join(futur, ["station_id", "carburant", "date"], "left")
                  .withColumn("hausse_24h", F.when(F.col("prix_max_24h") > F.col("prix") + SEUIL_HAUSSE, 1)
                              .otherwise(0).cast("double"))
                  .drop("prix_max_24h"))

    # ---------- 3. historique de la station (fenêtres glissantes, événements connus à t)
    quotidien = (ev.groupBy("station_id", "carburant", F.col("d_connu").alias("date"))
                 .agg(F.count("*").alias("nb_maj_j"), F.sum(F.coalesce("est_hausse", F.lit(0))).alias("nb_hausses_j")))
    g = grille.join(quotidien, ["station_id", "carburant", "date"], "left").fillna(0, ["nb_maj_j", "nb_hausses_j"])
    wr = lambda a, b: (Window.partitionBy("station_id", "carburant")  # noqa: E731
                       .orderBy(_jour(F.col("date"))).rangeBetween(a, b))
    g = (g.withColumn("nb_changements_7j", F.sum("nb_maj_j").over(wr(-6, 0)))
          .withColumn("nb_hausses_7j", F.sum("nb_hausses_j").over(wr(-6, 0)))
          .withColumn("nb_hausses_30j", F.sum("nb_hausses_j").over(wr(-29, 0)))
          .withColumn("ecart_moyenne_7j", F.round(F.col("prix") - F.coalesce(F.avg("prix").over(wr(-7, -1)),
                                                                           F.col("prix")), 4)))

    # ---------- 4. contexte département / national à t
    g = g.join(F.broadcast(stations.select("station_id", "code_departement",
                                           (F.col("type_route") == "Autoroute").cast("int").alias("est_autoroute"))),
               "station_id")
    wd = Window.partitionBy("code_departement", "carburant", "date")
    wn = Window.partitionBy("carburant", "date")
    g = (g.withColumn("prix_moy_dept", F.avg("prix").over(wd))
          .withColumn("ecart_moyenne_dept", F.round(F.col("prix") - F.col("prix_moy_dept"), 4))
          .withColumn("rang_pct_dept", F.percent_rank().over(wd.orderBy("prix")))
          .withColumn("pct_hausses_dept_24h", F.sum("nb_hausses_j").over(wd) / F.count("*").over(wd))
          .withColumn("prix_moy_nat", F.avg("prix").over(wn))
          .withColumn("ecart_moyenne_nat", F.round(F.col("prix") - F.col("prix_moy_nat"), 4))
          .withColumn("pct_hausses_nat_24h", F.sum("nb_hausses_j").over(wn) / F.count("*").over(wn)))

    tend = g.select("code_departement", "carburant", "date", "prix_moy_dept", "prix_moy_nat").distinct()
    wt = lambda *p: Window.partitionBy(*p).orderBy(_jour(F.col("date")))  # noqa: E731
    nat = (tend.select("carburant", "date", "prix_moy_nat").distinct()
           .withColumn("tendance_nat_7j", F.col("prix_moy_nat") -
                       F.first("prix_moy_nat").over(wt("carburant").rangeBetween(-7, -7)))
           .select("carburant", "date", "tendance_nat_7j"))
    dept = (tend.select("code_departement", "carburant", "date", "prix_moy_dept")
            .withColumn("tendance_dept_3j", F.col("prix_moy_dept") -
                        F.first("prix_moy_dept").over(wt("code_departement", "carburant").rangeBetween(-3, -3)))
            .select("code_departement", "carburant", "date", "tendance_dept_3j"))
    g = (g.join(nat, ["carburant", "date"], "left").join(dept, ["code_departement", "carburant", "date"], "left")
          .withColumn("jour_semaine", F.dayofweek("date"))
          .fillna(0.0, ["tendance_nat_7j", "tendance_dept_3j"]))

    cols = ["station_id", "carburant", "code_departement", "date", "snap_ts", "maj_ts"] + FEATURES_NUM
    if avec_cible:
        cols.append("hausse_24h")
    return g.where(F.col("date") >= F.lit(debut_demande).cast("date")).select(*cols)

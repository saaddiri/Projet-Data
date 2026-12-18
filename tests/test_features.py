"""Variables et cible du modèle « hausse dans les 24 h » : vérifie l'absence de fuite de données."""
import datetime as dt

import pytest
from pyspark.sql import functions as F

from common.features import FEATURES_NUM, construire


@pytest.fixture(scope="module")
def features(spark):
    ev = spark.createDataFrame([
        (1, "Gazole", 1.70, "2026-01-01 08:00:00"),
        (1, "Gazole", 1.75, "2026-01-03 15:00:00"),   # hausse après la photo de 12 h du 3
        (2, "Gazole", 1.80, "2026-01-02 10:00:00"),
        (1, "E85", 0.90, "2026-01-02 09:00:00"),      # carburant hors périmètre ML
    ], ["station_id", "carburant", "prix", "maj"]).withColumn("maj_ts", F.to_timestamp("maj")).drop("maj")
    st = spark.createDataFrame([(1, "75", "R"), (2, "75", "Autoroute")],
                               ["station_id", "code_departement", "type_route"])
    return {(r.station_id, str(r.date)): r
            for r in construire(ev, st, "2026-01-02", "2026-01-04", heure=12).collect()}


def test_colonnes_et_perimetre(features):
    une = next(iter(features.values()))
    assert set(FEATURES_NUM) <= set(une.asDict())
    assert all(r.carburant == "Gazole" for r in features.values())


def test_photos_quotidiennes(features):
    assert sorted(k for k in features if k[0] == 1) == [(1, "2026-01-02"), (1, "2026-01-03"), (1, "2026-01-04")]


def test_cible_hausse_24h(features):
    assert features[(1, "2026-01-02")].hausse_24h == 0.0   # rien dans ]2 jan 12 h ; 3 jan 12 h]
    assert features[(1, "2026-01-03")].hausse_24h == 1.0   # hausse le 3 à 15 h
    assert features[(1, "2026-01-04")].hausse_24h == 0.0


def test_pas_de_fuite_de_donnees(features):
    photo = features[(1, "2026-01-03")]
    assert photo.prix == pytest.approx(1.70)                # le prix futur n'est pas encore connu
    assert photo.snap_ts == dt.datetime(2026, 1, 3, 12, 0)
    assert photo.heures_depuis_maj == pytest.approx(52.0)
    assert features[(1, "2026-01-04")].variation_derniere == pytest.approx(0.05)


def test_contexte_departement(features):
    assert features[(2, "2026-01-03")].est_autoroute == 1
    assert features[(1, "2026-01-03")].ecart_moyenne_dept == pytest.approx(-0.05)  # 1,70 vs moyenne 1,75

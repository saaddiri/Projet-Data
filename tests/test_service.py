"""Réconciliation Lambda : le batch fait foi, le temps réel ne comble que les trous."""
from datetime import datetime

import pytest
from pyspark.sql import functions as F

from common.service import bilan_reconciliation, fusionner

COLS = ["station_id", "carburant", "prix", "maj", "source"]


def df(spark, lignes):
    return (spark.createDataFrame(lignes, COLS).withColumn("maj_ts", F.to_timestamp("maj")).drop("maj"))


@pytest.fixture(scope="module")
def chemins(spark):
    batch = df(spark, [(1, "Gazole", 1.70, "2026-01-01 08:00:00", "historique"),
                       (1, "Gazole", 1.72, "2026-01-02 08:00:00", "historique"),
                       (2, "Gazole", 1.80, "2026-01-02 09:00:00", "historique")])
    tr = df(spark, [(1, "Gazole", 1.72, "2026-01-02 08:00:00", "temps_reel"),    # déjà dans le batch
                    (2, "Gazole", 1.99, "2026-01-02 09:00:00", "temps_reel"),    # même relevé, prix différent
                    (1, "Gazole", 1.75, "2026-01-03 10:00:00", "temps_reel")])   # pas encore dans le batch
    return batch, tr


def test_fusion_batch_prioritaire(chemins):
    r = {(x.station_id, str(x.maj_ts)): (x.prix, x.source) for x in fusionner(*chemins).collect()}
    assert len(r) == 4                                                            # aucun doublon
    assert r[(2, "2026-01-02 09:00:00")] == (1.80, "historique")                  # le batch fait foi
    assert r[(1, "2026-01-03 10:00:00")] == (1.75, "temps_reel")                  # le temps réel complète


def test_fusion_sans_temps_reel(chemins):
    batch, tr = chemins
    assert fusionner(batch, tr.limit(0)).count() == 3


def test_bilan(chemins):
    batch, tr = chemins
    manque = df(batch.sparkSession, [(3, "E10", 1.60, "2026-01-02 12:00:00", "historique")])  # jamais vu par le flux
    b = bilan_reconciliation(batch.unionByName(manque), tr, datetime(2026, 1, 2, 10)).first()
    assert (b.releves_communs, b.communs_meme_prix, b.ajoutes_par_temps_reel) == (2, 1, 1)
    assert b.batch_seul_depuis_demarrage == 1                                     # seul le relevé après le démarrage

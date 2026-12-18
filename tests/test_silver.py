import datetime as dt

import pytest

pytest.importorskip("great_expectations")
from silver import typer  # noqa: E402

COLONNES = ["station_id", "carburant", "carburant_id", "valeur", "maj", "annee", "cp", "ville",
            "adresse", "latitude", "longitude", "pop", "services"]


def test_typer_formats_de_prix_et_dates(spark):
    bronze = spark.createDataFrame([
        ("75015001", " Gazole ", "1", "1706", "2024-03-01 08:15:00", 2024, "75015", "Paris", "rue A",
         "4884000", "229000", "R", ""),
        ("75015001", "SP98", "6", "1.859", "2026-12-18T10:05:00", 2026, "75015", "Paris", "rue A",
         "4884000", "229000", "R", ""),
    ], COLONNES)
    r = typer(bronze).orderBy("annee").collect()
    assert r[0].carburant == "Gazole"                 # espaces retirés
    assert r[0].prix == pytest.approx(1.706)          # ancien format en millièmes d'euro
    assert r[1].prix == pytest.approx(1.859)          # format actuel en euros
    assert r[0].maj_ts == dt.datetime(2024, 3, 1, 8, 15)
    assert r[1].maj_ts == dt.datetime(2026, 12, 18, 10, 5)
    assert r[0].latitude == pytest.approx(48.84)      # coordonnées en 1e-5 degré
    assert r[0].station_id == 75015001

"""Session Spark locale partagée par les tests (sans Delta : on teste les transformations pures)."""
import os
import sys
import time

import pytest

RACINE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(RACINE, "jobs"))

# Même fuseau que l'image de la plateforme : collect() rend les dates dans le fuseau de la machine,
# et les serveurs d'intégration continue sont en UTC.
os.environ["TZ"] = "Europe/Paris"
if hasattr(time, "tzset"):
    time.tzset()


@pytest.fixture(scope="session")
def spark():
    from pyspark.sql import SparkSession
    s = (SparkSession.builder.master("local[2]").appName("tests-observatoire")
         .config("spark.sql.session.timeZone", "Europe/Paris")
         .config("spark.sql.shuffle.partitions", "2")
         .config("spark.sql.legacy.timeParserPolicy", "CORRECTED")
         .config("spark.ui.enabled", "false")
         .getOrCreate())
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()

import datetime as dt
import json

import pytest

pytest.importorskip("delta")


def test_parse_message_api(spark):
    import streaming_temps_reel as st      # n'ouvre pas Kafka : le démarrage est dans main()
    msg = {"id": 75015001, "cp": "75015", "ville": "Paris", "adresse": "rue A",
           "latitude": "4884000", "longitude": "229000", "horaires_automate_24_24": "Oui",
           "services_service": ["Lavage", "Boutique"],
           "gazole_prix": 1.712, "gazole_maj": "2026-12-18T10:05:00+00:00",
           "sp98_prix": None, "sp98_maj": None,
           "e10_prix": 1.799, "e10_maj": "2026-12-17T18:00:00+00:00"}
    batch = spark.createDataFrame([(json.dumps(msg), dt.datetime(2026, 12, 18, 10, 10))],
                                  ["payload_json", "kafka_ts"])
    rows = {r.carburant: r for r in st.parse(batch).collect()}
    assert set(rows) == {"Gazole", "E10"}             # carburants absents ignorés
    g = rows["Gazole"]
    assert g.carburant_id == 1 and g.prix == pytest.approx(1.712)
    # « +00:00 » de l'API = heure de Paris en réalité : l'horodatage est conservé tel quel
    assert g.maj_ts == dt.datetime(2026, 12, 18, 10, 5)
    assert g.automate_24_24 is True
    assert g.services == "Lavage | Boutique"
    assert g.latitude == pytest.approx(48.84)

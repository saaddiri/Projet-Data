"""Configuration centrale des jobs Spark (chemins du lakehouse, connexions)."""
import os

LAKEHOUSE = os.environ.get("LAKEHOUSE", "/data/lakehouse")
LANDING = os.environ.get("LANDING", "/data/landing")

# --- Couche Bronze (données brutes) ---
BRONZE_PRIX_TEMPS_REEL = f"{LAKEHOUSE}/bronze/prix_temps_reel"
BRONZE_PRIX_HISTORIQUE = f"{LAKEHOUSE}/bronze/prix_historique"
# --- Couche Silver (nettoyée, dédoublonnée, contrôlée) ---
SILVER_PRIX = f"{LAKEHOUSE}/silver/prix"                      # chemin batch (historique)
SILVER_PRIX_TEMPS_REEL = f"{LAKEHOUSE}/silver/prix_temps_reel"  # chemin temps réel
SILVER_STATIONS = f"{LAKEHOUSE}/silver/stations"
SILVER_QUARANTAINE = f"{LAKEHOUSE}/silver/quarantaine_prix"
# --- Couche Gold (analytique, ML) ---
GOLD = f"{LAKEHOUSE}/gold"
GOLD_DIM_STATION = f"{GOLD}/dim_station"
GOLD_DIM_CARBURANT = f"{GOLD}/dim_carburant"
GOLD_DIM_TEMPS = f"{GOLD}/dim_temps"
GOLD_FAIT_PRIX_JOUR = f"{GOLD}/fait_prix_jour"
GOLD_CUBE_PRIX = f"{GOLD}/cube_prix"
GOLD_PRIX_ACTUELS = f"{GOLD}/prix_actuels"
GOLD_FEATURES_ML = f"{GOLD}/features_hausse_24h"
GOLD_PREDICTIONS = f"{GOLD}/predictions_hausse_24h"
QUALITY_RESULTS = f"{LAKEHOUSE}/monitoring/qualite_resultats"
CHECKPOINTS = f"{LAKEHOUSE}/_checkpoints"

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
KAFKA_TOPIC = os.environ.get("KAFKA_TOPIC", "prix-carburants-temps-reel")

DWH_URL = (f"jdbc:postgresql://{os.environ.get('DWH_HOST', 'postgres')}:"
           f"{os.environ.get('DWH_PORT', '5432')}/{os.environ.get('DWH_DB', 'dwh')}")
DWH_PROPS = {
    "user": os.environ.get("DWH_USER", "dwh_writer"),
    "password": os.environ.get("DWH_PASSWORD", ""),
    "driver": "org.postgresql.Driver",
}
MLFLOW_TRACKING_URI = os.environ.get("MLFLOW_TRACKING_URI", "http://mlflow:5000")

# Carburants : identifiant officiel -> libellé
CARBURANTS = {1: "Gazole", 2: "SP95", 3: "E85", 4: "GPLc", 5: "E10", 6: "SP98"}
# Bornes de plausibilité des prix (€/L), utilisées par la qualité et le nettoyage
PRIX_MIN, PRIX_MAX = 0.30, 4.00

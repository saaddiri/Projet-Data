"""Documentation métier des tables, colonnes et termes du glossaire (publiée dans OpenMetadata)."""

TABLES = {
    "topic": "Flux temps réel : 1 message JSON par station-service, publié par NiFi toutes les 10 minutes "
             "à partir de l'API Opendatasoft « prix-des-carburants-en-france-flux-instantane-v2 ». Clé = id station.",
    # Bronze
    "prix_temps_reel": "BRONZE — messages Kafka bruts (JSON) + métadonnées (topic, partition, offset, horodatage). "
                       "Écriture idempotente par micro-batch (txnAppId/txnVersion).",
    "prix_historique": "BRONZE — relevés de prix des archives annuelles XML (2024 → aujourd'hui), "
                       "valeurs brutes en texte, 1 ligne par relevé, partitionné par année.",
    # Silver
    "prix": "SILVER — prix nettoyés, typés et dédoublonnés (station, carburant, horodatage). "
            "Contrôlés par Great Expectations ; lignes invalides en quarantaine.",
    "stations": "SILVER — référentiel des stations-service (adresse, coordonnées, département, région, services).",
    "prix_actuels_rt": "SILVER (temps réel) — dernier prix connu par station et carburant, mis à jour par MERGE.",
    "quarantaine_prix": "SILVER — lignes rejetées par les règles de qualité, avec le motif du rejet.",
    # Gold
    "dim_station": "GOLD — dimension station du modèle en étoile.",
    "dim_carburant": "GOLD — dimension carburant (Gazole, SP95, SP98, E10, E85, GPLc).",
    "dim_temps": "GOLD — dimension calendrier (jour, semaine, mois, trimestre, année).",
    "fait_prix_jour": "GOLD — table de faits : prix moyen / min / max / ouverture / clôture par station, carburant et jour.",
    "cube_prix": "GOLD — cube analytique Spark SQL : CUBE(région, département, carburant) × ROLLUP(année, mois). "
                 "La colonne « niveau » indique la combinaison de dimensions agrégées.",
    "prix_actuels": "GOLD — dernier prix par station et carburant avec rang départemental / national (besoin : "
                    "où faire le plein au meilleur prix maintenant ?).",
    "evolution_nationale_jour": "GOLD — prix moyen national par jour et carburant.",
    "prix_jour_departement": "GOLD — prix moyen par jour, département et carburant.",
    "features_hausse_24h": "GOLD — jeu d'apprentissage : photo quotidienne (12 h) par station × carburant, "
                           "variables connues à l'instant t et cible hausse_24h.",
    "predictions_hausse_24h": "GOLD — probabilité de hausse du prix dans les 24 h (modèle Spark MLlib en production).",
    "predictions_historique": "GOLD — historique de toutes les prédictions (suivi de la performance du modèle).",
    "qualite_resultats": "MONITORING — résultat de chaque attente Great Expectations à chaque exécution.",
    "reconciliation_lambda": "MONITORING — réconciliation des chemins batch et temps réel, mesurée à chaque calcul "
                             "de Gold : relevés communs, accord des prix, apport de chaque chemin.",
    # PostgreSQL
    "changements_prix": "SERVICE (temps réel) — hausses et baisses détectées en direct par le streaming.",
    "prix_moyens_national": "SERVICE (temps réel) — prix moyen national par carburant à chaque micro-batch.",
    "streaming_batches": "MONITORING — métriques de chaque micro-batch du streaming (volumes, latence, durée).",
}

COLONNES = {
    "releves_communs": "Relevés présents dans les deux chemins (même station, carburant et horodatage)",
    "communs_meme_prix": "Relevés communs dont le prix est identique dans les deux chemins",
    "ajoutes_par_temps_reel": "Relevés apportés par le temps réel, absents de l'archive",
    "batch_seul_depuis_demarrage": "Relevés de l'archive postérieurs au démarrage du flux et jamais vus par lui",
    "station_id": "Identifiant officiel du point de vente (pdv)",
    "carburant": "Libellé du carburant (Gazole, SP95, SP98, E10, E85, GPLc)",
    "carburant_id": "Identifiant officiel du carburant (1 à 6)",
    "prix": "Prix à la pompe en euros par litre",
    "maj_ts": "Date et heure de mise à jour du prix par la station (heure de Paris)",
    "date_maj": "Date de mise à jour du prix",
    "cp": "Code postal de la station",
    "ville": "Commune de la station",
    "adresse": "Adresse postale de la station (adresse d'un commerce, pas d'une personne)",
    "latitude": "Latitude WGS84 (degrés décimaux)",
    "longitude": "Longitude WGS84 (degrés décimaux)",
    "code_departement": "Code INSEE du département (2A/2B pour la Corse)",
    "departement": "Nom du département",
    "region": "Nom de la région (découpage 2016)",
    "pop": "Type d'implantation : R = route, A = autoroute",
    "type_route": "Route ou Autoroute",
    "source": "Chemin d'origine de la donnée : historique (batch) ou temps_reel (streaming)",
    "ingestion_ts": "Horodatage d'intégration dans le lakehouse",
    "prix_moyen": "Prix moyen (€/L)",
    "prix_min": "Prix minimum (€/L)",
    "prix_max": "Prix maximum (€/L)",
    "nb_releves": "Nombre de relevés de prix",
    "nb_stations": "Nombre de stations distinctes",
    "niveau": "Niveau d'agrégation du cube (combinaison de dimensions non agrégées)",
    "rang_departement": "Rang du prix dans le département (1 = le moins cher)",
    "rang_national": "Rang du prix en France (1 = le moins cher)",
    "hausse_24h": "Cible ML : 1 si un prix plus élevé est publié dans les 24 h suivant la photo",
    "proba_hausse_24h": "Probabilité de hausse du prix dans les 24 h selon le modèle",
    "hausse_prevue": "Prédiction binaire du modèle (1 = hausse prévue)",
    "version_modele": "Version du modèle MLflow utilisée",
    "motif": "Raison du rejet en quarantaine",
    "variation": "Variation de prix (nouveau − ancien), en €/L",
    "sens": "Sens du changement de prix : hausse ou baisse",
    "payload_json": "Message JSON brut reçu de Kafka",
}

GLOSSAIRE = {
    "Station": "Point de vente de carburant (pdv) déclaré sur prix-carburants.gouv.fr, identifié par un id officiel.",
    "Carburant": "Type de carburant vendu : Gazole, SP95, SP98, E10 (SP95-E10), E85 (superéthanol), GPLc.",
    "Prix_affiche": "Prix à la pompe en euros par litre, déclaré par la station à chaque changement.",
    "Hausse_24h": "Événement « une station publie un prix plus élevé dans les 24 heures qui suivent ».",
    "Prix_actuel": "Dernier prix déclaré par une station pour un carburant (considéré récent s'il date de moins de 7 jours).",
    "Architecture_Lambda": "Architecture combinant un chemin batch (historique, recalcul complet) et un chemin "
                           "temps réel (flux continu), fusionnés dans une vue de service.",
    "Cube_analytique": "Agrégats pré-calculés sur toutes les combinaisons de dimensions (GROUP BY CUBE / ROLLUP).",
}

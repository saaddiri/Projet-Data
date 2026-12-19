# Fiche de proposition de projet

**Processus Décisionnel Big Data, EMSI, 2026-2027.** Trinôme : Saad DIRI · Aicha ELHAMAOUI · Sara NAIM. Professeure : Lamia KARIM

| | |
|---|---|
| **1. Titre et problème métier** | **Observatoire des prix des carburants en temps réel.** Les prix varient d'une station à l'autre et changent souvent. L'information est publique mais inexploitable telle quelle. Le projet dit où faire le plein maintenant, s'il faut le faire avant demain, et comment les prix évoluent. |
| **2. Sources de données** | **Flux** : API publique data.economie.gouv.fr, JSON, environ 9 850 stations, interrogée toutes les 10 minutes. **Lots** : archives annuelles 2024 à 2026 de donnees.roulez-eco.fr, XML compressé, 1,13 Go et plus de 15 millions de relevés. Accès libre par HTTP, Licence Ouverte Etalab. |
| **3. Architecture** | **Lambda**, en médaillon Bronze, Silver, Gold. L'historique existe en archives et non en flux, l'API ne donne que l'état courant, et Kafka ne conserve que 7 jours : Kappa ne pourrait pas reconstruire l'historique. Les deux chemins sont réconciliés dans Gold, où le batch fait foi. |
| **4. Question prédictive et indicateurs** | **Le prix d'un carburant dans une station va-t-il augmenter dans les 24 heures ?** Classification avec Spark MLlib, évaluée par AUC-PR, rappel et précision. Indicateurs : prix courant et rang local, probabilité de hausse, prix moyen par région, carburant et période. |
| **5. Données personnelles et RGPD** | Aucune dans les données métier : les stations sont des établissements commerciaux. Seuls les comptes des outils sont personnels. Mesures : minimisation des colonnes collectées, conservation limitée, accès en lecture seule, secrets hors du code, classification dans le catalogue. |
| **6. Rôles et stack** | **Saad DIRI** : ingestion, lakehouse et qualité (NiFi, Kafka, Spark Streaming, Delta Lake, Great Expectations). **Aicha ELHAMAOUI** : analytics et ML (cube Spark SQL, Spark MLlib, MLflow). **Sara NAIM** : orchestration, visualisation et gouvernance (Airflow, Superset, Grafana, OpenMetadata). Le tout en Docker Compose, sur un poste local. |

| **Critère** | **Respect** |
|---|---|
| Données réelles et volumineuses | Plus de 15 millions de relevés déclarés par les stations |
| Batch et temps réel | Archives traitées chaque nuit, API toutes les 10 minutes |
| Cas MLlib | Prévision des hausses à 24 heures |
| Faisable en local | Docker Compose, 8 Go alloués à Docker |
| Sujet distinct des autres groupes | À confirmer avec l'enseignante |

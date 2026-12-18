# Script de démonstration — soutenance (≈ 12 minutes)

> Préparer **30 minutes avant** : les services mettent quelques minutes à démarrer (NiFi ≈ 3 min).
> Docker Desktop : 8 Go minimum alloués.

## 0. Préparation (avant la soutenance)

```powershell
docker compose --profile demo up -d                 # NiFi, Kafka, streaming, Superset, Grafana
docker compose --profile ml up -d                   # MLflow
docker compose ps                                   # tout doit être "Up" / "healthy"
```
Ouvrir les onglets du navigateur : NiFi, Grafana, Superset, MLflow, Airflow (captures d'écran si Airflow
ne peut pas tourner en même temps), OpenMetadata (idem).

## 1. Le besoin (1 min) — [ton nom]
- Deux questions : où faire le plein au meilleur prix maintenant ? Le prix va-t-il augmenter dans les 24 h ?
- Données publiques : ~9 850 stations, prix déclarés à chaque changement, historique depuis 2024 (15 M de relevés).

## 2. L'architecture Lambda (1 min) — [ton nom]
- Schéma du README : chemin temps réel (NiFi → Kafka → Spark Streaming) + chemin batch (XML → Spark) → Delta → PostgreSQL.
- `docker compose config --profiles` : 7 profils pour tenir dans 8 Go.

## 3. Ingestion en direct (2 min) — [ton nom]
- **NiFi** (http://localhost:8091/nifi) : ouvrir « 1. Temps reel » → montrer InvokeHTTP (10 min), SplitJson,
  PublishKafka ; compteurs In/Out ≈ 9 847 par cycle. Ouvrir « 2. Historique ».
- **Kafka** : `docker exec fuel-kafka-1 kafka-run-class org.apache.kafka.tools.GetOffsetShell --bootstrap-server localhost:9092 --topic prix-carburants-temps-reel`
- **Spark UI** (http://localhost:4040) → onglet Structured Streaming : débit, durée des micro-batchs.

## 4. Lakehouse et qualité (2 min) — Sara
- Couches Bronze / Silver / Gold (README) ; montrer `jobs/silver.py` (quarantaine + Great Expectations).
- Grafana → panneau « Contrôles qualité Great Expectations » : 17/17, 18 prix aberrants mis en quarantaine.
- Montrer le cube : Superset → onglet 3 → tableau croisé région × année.

## 5. Machine learning (2 min) — Aicha
- **MLflow** (http://localhost:5000) → expérience `observatoire_hausse_prix_24h` : comparer les 3 runs
  (AUC-PR, rappel…), ouvrir `importance_variables.json`, onglet Models → alias `production`.
- Expliquer la cible (hausse dans les 24 h) et l'absence de fuite de données (variables connues à t).

## 6. Restitution (2 min) — Aicha
- **Grafana** (http://localhost:3000) : écran temps réel ; changer le carburant / département ;
  montrer les hausses et baisses détectées en direct.
- **Superset** (http://localhost:8088) : onglet 1 (meilleur prix maintenant, carte), onglet 2 (stations à risque).
  Se connecter avec le compte `analyste` pour montrer l'accès en lecture seule.

## 7. Orchestration et gouvernance (2 min) — Sara / [ton nom]
- **Airflow** (http://localhost:8080) : DAG `observatoire_chaine_batch` (vue Graph), dernier run vert.
- **OpenMetadata** (http://localhost:8585) : rechercher `cube_prix` → description, tags Couche.Gold +
  RGPD.DonneePublique, onglet Lineage (Kafka → Bronze → Silver → Gold → PostgreSQL), glossaire.
- RGPD : aucune donnée personnelle métier, minimisation, conservation, moindre privilège.

## Questions probables du jury
| Question | Éléments de réponse |
|----------|---------------------|
| Pourquoi Lambda et pas Kappa ? | L'historique arrive en archives XML annuelles (batch par nature) ; le batch recalcule de façon fiable, le streaming donne la fraîcheur. |
| Pourquoi PostgreSQL en plus de Delta ? | Superset/Grafana ne lisent pas Delta nativement ; couche de service légère plutôt qu'un Thrift Server. |
| Que se passe-t-il si Kafka tombe ? | NiFi met les messages en attente (back-pressure) ; le streaming reprend depuis son checkpoint ; Bronze est idempotent. |
| Comment évitez-vous la fuite de données en ML ? | Variables uniquement sur les événements antérieurs à la photo ; découpage temporel train/test. |
| Pourquoi l'AUC-PR ? | Classe positive rare (≈ 12 %) : l'AUC-ROC est trop optimiste. |
| Comment savez-vous que le code est juste ? | 12 tests pytest (prix, dates, cible ML sans fuite, DAGs) relancés par GitHub Actions à chaque push, + 17 attentes Great Expectations sur les données à chaque chargement. |
| Données personnelles ? | Stations = personnes morales, données publiques ; seuls les comptes utilisateurs sont personnels. |

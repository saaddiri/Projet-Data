# Observatoire des prix des carburants en temps réel

Plateforme décisionnelle Big Data (architecture **Lambda**) sur les prix des carburants en France.
Projet Processus Décisionnel Big Data — EMSI — 2026-2027 — trinôme : Saad DIRI, Sara NAIM, Aicha ELHAMAOUI —
professeure : Lamia KARIM.

- **Où faire le plein au meilleur prix maintenant ?** → prix temps réel (toutes les 10 min)
- **Le prix d'une station va-t-il augmenter dans les 24 h ?** → modèle Spark MLlib suivi dans MLflow
- **Comment les prix évoluent-ils depuis 2024 ?** → cube Spark SQL (région × département × carburant × temps)

## Architecture

![Schéma d'architecture](docs/rapport/images/archi.png)

Les deux chemins sont réconciliés dans Gold (`jobs/common/service.py`) : **le batch fait foi, le temps réel comble ce qui
manque**. Le résultat est mesuré à chaque exécution dans `monitoring.reconciliation_lambda`. La justification de Lambda
par rapport à Kappa figure au § 3 du [rapport](docs/rapport/rapport.md).

| Couche | Tables Delta (`/data/lakehouse`) |
|--------|----------------------------------|
| Bronze | `prix_historique` (15 M relevés XML), `prix_temps_reel` (messages Kafka bruts) |
| Silver | `prix`, `prix_temps_reel`, `prix_actuels_rt`, `stations`, `quarantaine_prix` |
| Gold   | `dim_station`, `dim_carburant`, `dim_temps`, `fait_prix_jour`, `cube_prix`, `prix_actuels`, `features_hausse_24h`, `predictions_hausse_24h`… |

## Prérequis
- Docker Desktop (8 Go de mémoire minimum alloués, 10 Go recommandés), ~25 Go de disque.
- Copier `.env.example` en `.env` et remplacer les mots de passe.

## Démarrage

La machine ne permet pas de lancer les 13 services à la fois : ils sont regroupés en **profils**.

```powershell
docker compose build                                                     # image plateforme (≈ 15 min la 1re fois)
docker compose --profile ingestion --profile streaming up -d             # temps réel : NiFi, Kafka, Spark, Grafana
docker compose --profile batch up -d                                     # Airflow + MLflow
docker compose --profile viz up -d                                       # Superset + Grafana
docker compose --profile governance up -d                                # OpenMetadata (+ Elasticsearch)
docker compose --profile demo up -d                                      # démonstration temps réel complète
```

Sous Windows, `scripts\1_Demarrer.cmd` lance les écrans principaux et les ouvre quand ils sont prêts, `scripts\2_Catalogue.cmd`
bascule vers OpenMetadata et `scripts\3_Arreter.cmd` arrête tout (double-clic). Au tout premier lancement, les tables sont vides :
déclencher une fois le DAG `observatoire_chaine_batch` dans Airflow, qui télécharge l'historique et entraîne le modèle.

Le flux NiFi est déployé automatiquement (`nifi-init`). Pour le redéployer : `python nifi/deploy_flow.py --force`.

## Interfaces (identifiants dans `.env`)

| Service | URL | Rôle |
|---------|-----|------|
| NiFi | http://localhost:8091/nifi | Ingestion (flux temps réel + historique) |
| Spark UI (streaming) | http://localhost:4040 | Suivi du job de streaming |
| Airflow | http://localhost:8080 | Orchestration (3 DAGs) |
| MLflow | http://localhost:5000 | Expériences et registre de modèles |
| Superset | http://localhost:8088 | Dashboard métier (3 onglets) |
| Grafana | http://localhost:3000 | Suivi temps réel |
| OpenMetadata | http://localhost:8585 | Catalogue, lignage, glossaire (`admin@open-metadata.org`) |
| PostgreSQL | localhost:5433 | Entrepôt de service `dwh` |

## Chaîne batch (DAG Airflow `observatoire_chaine_batch`, tous les jours à 5 h 30)

`verifier_sources → declencher_nifi_historique → attendre_landing → bronze → silver_qualite → gold_cube
→ features_ml → (lundi) ml_entrainement → ml_prediction → catalogue_openmetadata`

Autres DAGs : `observatoire_prediction_horaire` (prédictions chaque heure + contrôle de fraîcheur du flux),
`observatoire_maintenance` (OPTIMIZE / VACUUM hebdomadaires).

Exécuter un job à la main (PowerShell) :
```powershell
docker compose --profile batch run --rm --no-deps --entrypoint bash airflow -c "/opt/spark-venv/bin/spark-submit --driver-memory 2500m /opt/project/jobs/gold.py"
```

## Arborescence

```
docker-compose.yml        plateforme complète (profils)
docker/                   image plateforme, init PostgreSQL, config Superset / Grafana
nifi/deploy_flow.py       flux NiFi « as code » (API REST)
jobs/                     jobs Spark : streaming, bronze, silver, gold, features, ML, maintenance
jobs/common/              configuration, session Spark, qualité, réconciliation Lambda, variables ML
dags/                     DAGs Airflow
superset/                 dashboard Superset « as code »
governance/               catalogue OpenMetadata, descriptions, RGPD et sécurité
tests/                    tests automatiques (pytest) : transformations Spark, cible ML, DAGs
.github/workflows/ci.yml  intégration continue GitHub Actions (ruff, tests, docker compose config)
scripts/demarrer.ps1      lancement, bascule vers le catalogue et arrêt (voir Démarrage)
scripts/jeu_de_donnees.py télécharge l'historique complet ou régénère l'échantillon
jeu_de_donnees/           échantillon réel : 100 stations (XML, CSV) et 100 messages de l'API (JSON)
docs/                     cadrage, rapport, présentation
```

## Tests et intégration continue

18 tests `pytest` vérifient les transformations critiques : conversion des prix et des dates (Silver),
lecture des messages de l'API (flux temps réel), départements et Corse 2A/2B, réconciliation des deux chemins Lambda, construction de la cible
« hausse dans les 24 h » **sans fuite de données**, et chargement des DAG Airflow.
Le workflow `.github/workflows/ci.yml` les relance à chaque `push`, avec l'analyse statique `ruff` et la validation du fichier Docker Compose.

Lancer les tests en local, dans l'image de la plateforme (PowerShell) :
```powershell
docker compose --profile batch run --rm --no-deps -v ${PWD}/tests:/opt/project/tests:ro --entrypoint bash airflow -c "/opt/spark-venv/bin/pip install -q pytest && /opt/spark-venv/bin/python -m pytest -q -p no:cacheprovider /opt/project/tests --ignore=/opt/project/tests/test_dags.py"
docker compose --profile batch run --rm --no-deps -v ${PWD}/tests:/opt/project/tests:ro -v ${PWD}/dags:/opt/project/dags:ro --entrypoint bash airflow -c "pip install -q pytest && python -m pytest -q -p no:cacheprovider /opt/project/tests/test_dags.py"
```

## Source des données
Ministère de l'Économie — [prix-carburants.gouv.fr](https://www.prix-carburants.gouv.fr/rubrique/opendata/) —
Licence Ouverte / Open Licence v2.0 (Etalab).

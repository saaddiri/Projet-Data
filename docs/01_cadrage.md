# 01 — Cadrage du projet

**Observatoire des prix des carburants en temps réel**
Projet Processus Décisionnel Big Data — EMSI — 2026-2027
Trinôme : [ton nom], Sara NAIM, Aicha ELHAMAOUI

---

## 1. Besoins métier

| # | Besoin | Question métier | Livrable |
|---|--------|-----------------|----------|
| B1 | **Où faire le plein au meilleur prix maintenant ?** | Quelle est la station la moins chère pour mon carburant, dans mon département, à l'instant T ? | Table `gold.prix_actuels` + classement par département, dashboard Superset, écran Grafana temps réel |
| B2 | **Le prix d'une station va-t-il augmenter dans les 24 h ?** | Pour une station et un carburant donnés, quelle est la probabilité d'une hausse dans les 24 prochaines heures ? | Modèle Spark MLlib suivi dans MLflow, table `gold.predictions_hausse_24h` |
| B3 | Analyse de l'évolution des prix depuis 2024 | Comment évoluent les prix par région / département / carburant / mois ? | Cube Spark SQL `gold.cube_prix` |

Utilisateurs cibles : automobilistes / gestionnaires de flottes (B1, B2), analystes (B3), équipe data (monitoring, qualité, catalogue).

## 2. Sources de données (vérifiées le 18/12/2026)

| Source | URL | Format | Fréquence | Volume | Usage |
|--------|-----|--------|-----------|--------|-------|
| Flux instantané v2 (API Opendatasoft) | `https://data.economie.gouv.fr/api/explore/v2.1/catalog/datasets/prix-des-carburants-en-france-flux-instantane-v2/exports/json` | JSON | toutes les 10 min | ~9 850 stations | **Chemin temps réel** (NiFi → Kafka → Spark Streaming) |
| Flux instantané (XML) | `https://donnees.roulez-eco.fr/opendata/instantane` | ZIP/XML | toutes les 10 min | ~1 Mo zippé | Source de secours |
| Historique annuel 2024 | `https://donnees.roulez-eco.fr/opendata/annee/2024` | ZIP/XML | figé | 27 Mo zippé | **Chemin batch** |
| Historique annuel 2025 | `https://donnees.roulez-eco.fr/opendata/annee/2025` | ZIP/XML | figé | 32 Mo zippé | **Chemin batch** |
| Historique annuel 2026 | `https://donnees.roulez-eco.fr/opendata/annee/2026` | ZIP/XML | quotidien | 36 Mo zippé | **Chemin batch** |

**Licence :** Licence Ouverte / Open Licence v2.0 (Etalab) — réutilisation libre avec mention de la source
(« Ministère de l'Économie — prix-carburants.gouv.fr »).

**Structure d'un point de vente (pdv)** : `id`, `latitude`/`longitude` (×100 000, format PTV), `cp`, `pop` (R = route, A = autoroute),
`adresse`, `ville`, `horaires`, `services`, liste de `prix` (`nom`, `id`, `maj`, `valeur`), liste de `rupture`.
Carburants : Gazole (1), SP95 (2), E85 (3), GPLc (4), E10 (5), SP98 (6).

## 3. Architecture retenue : Lambda

```
                       ┌──────────────── CHEMIN BATCH (historique depuis 2024) ───────────────┐
 roulez-eco (ZIP/XML) ─┤ NiFi (téléchargement) → landing → Spark batch → Bronze → Silver → Gold │
                       └─────────────────────────────────────────────────────────────────────────┘
                       ┌──────────────── CHEMIN TEMPS RÉEL (toutes les 10 min) ───────────────┐
 API Opendatasoft ─────┤ NiFi (InvokeHTTP) → Kafka → Spark Structured Streaming → Bronze/Silver  │
                       └─────────────────────────────────────────────────────────────────────────┘
                       ┌──────────────── COUCHE DE SERVICE ───────────────────────────────────┐
                       │ Gold (Delta) → PostgreSQL « dwh » → Superset (métier) / Grafana (temps réel) │
                       └─────────────────────────────────────────────────────────────────────────┘
 Transverse : Great Expectations (qualité) · Spark MLlib + MLflow (ML) · Airflow (orchestration)
              OpenMetadata (catalogue, lignage) · Docker Compose · Git/GitHub
```

## 4. Contraintes techniques identifiées

- **Mémoire** : Docker Desktop dispose de 8 Go sur une machine de 15,4 Go / 4 cœurs. Les 13 services ne peuvent pas tourner
  simultanément → la plateforme est découpée en **profils Docker Compose** lancés selon le besoin, et un mode « démo ».
- **Volume** : ~10 000 stations × 6 carburants × ~3 ans de changements de prix → plusieurs dizaines de millions de lignes.
  Spark tourne en mode local (4 cœurs) ; l'entraînement ML se fait sur un échantillon temporel.
- **Données publiques** : aucune donnée personnelle dans les sources (stations = personnes morales) → voir dossier RGPD.

## 5. Répartition des rôles du trinôme

| Membre | Responsabilité principale | Étapes du cahier des charges |
|--------|---------------------------|------------------------------|
| **[ton nom]** — chef de projet / ingénieur plateforme | Environnement Docker, ingestion NiFi + Kafka, Spark Streaming, orchestration Airflow | 2, 3, 8 |
| **Sara NAIM** — ingénieure data / gouvernance | Lakehouse Bronze / Silver / Gold, Great Expectations, cube Spark SQL, OpenMetadata, RGPD | 4, 5, 6, 10 |
| **Aicha ELHAMAOUI** — data scientist / BI | Modèle Spark MLlib, MLflow, dashboard Superset, monitoring Grafana | 7, 9 |
| **Tous** | Cadrage, rapport, présentation, démonstration | 1, 11 |

Chaque membre doit savoir expliquer **toute** la chaîne lors de la soutenance, et en détail sa propre partie.

## 6. Critères de réussite

1. Les prix temps réel arrivent dans Kafka toutes les 10 minutes et sont visibles dans Grafana en moins de 2 minutes.
2. L'historique 2024 → aujourd'hui est chargé dans Bronze, nettoyé dans Silver (contrôlé par Great Expectations) et agrégé dans Gold.
3. Le modèle de prévision de hausse 24 h est entraîné, évalué (AUC, précision, rappel, F1) et tracé dans MLflow.
4. Un DAG Airflow exécute toute la chaîne batch sans intervention.
5. Le dashboard Superset répond aux besoins B1, B2, B3.
6. Les tables sont documentées dans OpenMetadata avec leur lignage ; le RGPD et la sécurité sont traités.
7. Toute la plateforme démarre avec Docker Compose et le code est versionné sur Git.

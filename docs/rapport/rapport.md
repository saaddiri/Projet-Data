# Observatoire des prix des carburants en temps réel

**Projet Processus Décisionnel Big Data — EMSI — 2026-2027**
Trinôme : [ton nom] · Sara NAIM · Aicha ELHAMAOUI

---

## 1. Introduction et besoins métier

Le prix des carburants varie fortement d'une station à l'autre et d'un jour à l'autre. Les stations françaises
ont l'obligation de déclarer chaque changement de prix sur prix-carburants.gouv.fr, et ces données sont publiées
en open data. Ce projet construit une plateforme décisionnelle Big Data qui exploite ces données en continu.

| Besoin | Question | Réponse apportée |
|--------|----------|------------------|
| B1 | Où faire le plein au meilleur prix **maintenant** ? | Prix rafraîchis toutes les 10 minutes, classement des stations par département |
| B2 | Le prix d'une station va-t-il **augmenter dans les 24 h** ? | Modèle de classification Spark MLlib, probabilité recalculée chaque heure |
| B3 | Comment les prix ont-ils évolué depuis 2024 ? | Cube analytique Spark SQL (région × département × carburant × temps) |

Répartition des rôles :

| Membre | Responsabilité |
|--------|----------------|
| [ton nom] | Environnement Docker, ingestion NiFi/Kafka, streaming Spark, orchestration Airflow |
| Sara NAIM | Lakehouse Bronze/Silver/Gold, Great Expectations, cube Spark SQL, OpenMetadata, RGPD |
| Aicha ELHAMAOUI | Machine learning MLlib + MLflow, dashboard Superset, monitoring Grafana |

## 2. Sources de données

| Source | Format | Fréquence | Volume | Chemin |
|--------|--------|-----------|--------|--------|
| API Opendatasoft « flux instantané v2 » (data.economie.gouv.fr) | JSON | 10 min | 9 847 stations, 8,6 Mo par appel | Temps réel |
| Archives annuelles 2024, 2025, 2026 (donnees.roulez-eco.fr) | ZIP → XML (ISO-8859-1) | annuelle / quotidienne | 1,13 Go de XML, 15,16 M de relevés | Batch |

Chaque station (`pdv`) possède un identifiant, des coordonnées (×100 000), un code postal, une adresse, des services
et une liste de prix (`nom`, `id`, `maj`, `valeur`). Six carburants : Gazole, SP95, E85, GPLc, E10, SP98.

**Point d'attention découvert lors du cadrage** : l'API indique `+00:00` sur les horodatages alors qu'il s'agit en
réalité de l'heure légale de Paris (identique au flux XML brut). Les horodatages sont donc interprétés en
`Europe/Paris`, sinon tous les prix auraient été décalés d'une heure.

Licence : Licence Ouverte / Open Licence v2.0 (Etalab).

## 3. Architecture Lambda et choix technologiques

L'architecture **Lambda** combine :
- un **chemin batch** (batch layer) qui recalcule de façon fiable et complète l'historique depuis 2024 ;
- un **chemin temps réel** (speed layer) qui intègre en continu les prix publiés toutes les 10 minutes ;
- une **vue de service** qui fusionne les deux : `silver/prix` (batch) ∪ `silver/prix_temps_reel` (temps réel),
  dédoublonnés sur (station, carburant, horodatage), puis publiés dans PostgreSQL.

```
 API ──NiFi──► Kafka ──► Spark Structured Streaming ──► Bronze/Silver (temps réel) ──► PostgreSQL rt.* ──► Grafana
 XML ──NiFi──► landing ──► Spark batch ──► Bronze ──► Silver ──► Gold (étoile, cube, ML) ──► PostgreSQL gold.* ──► Superset
```

| Technologie | Rôle dans le projet |
|-------------|---------------------|
| Apache NiFi 1.28 | Appel de l'API toutes les 10 min, découpage par station, publication Kafka ; téléchargement des archives |
| Apache Kafka (KRaft) | Topic `prix-carburants-temps-reel`, 3 partitions, rétention 7 jours, clé = id station |
| Apache Spark 3.5 | Streaming (micro-batchs de 30 s) et batch (XML, nettoyage, agrégations) |
| Delta Lake 3.3 | Stockage transactionnel (ACID, MERGE, time travel, replaceWhere) des 3 couches |
| Great Expectations 1.5 | 17 attentes de qualité, résultats historisés, attentes bloquantes |
| Spark SQL | Modèle en étoile et cube `GROUP BY CUBE … ROLLUP` |
| Spark MLlib | Classification binaire (3 algorithmes comparés) |
| MLflow 2.19 | Suivi des expériences, registre de modèles, alias « production » |
| Apache Airflow 2.9 | 3 DAGs : chaîne quotidienne, prédiction horaire, maintenance |
| Apache Superset 4.1 | Dashboard métier (3 onglets = 3 besoins) |
| Grafana 11.4 | Écran de suivi temps réel (12 panneaux) |
| OpenMetadata 2.1 | Catalogue, lignage, glossaire, classification RGPD |
| Docker Compose | 15 services, 7 profils |
| Git | Versionnement (commits par étape) |

**Pourquoi une couche de service PostgreSQL ?** Superset et Grafana ne lisent pas nativement Delta Lake.
Plutôt que d'ajouter un Spark Thrift Server (gourmand en mémoire), les tables Gold et temps réel sont publiées
par JDBC dans un PostgreSQL `dwh`, avec un compte en lecture seule pour les outils de restitution.

## 4. Environnement Docker Compose

La machine de développement dispose de 15,4 Go de RAM dont **8 Go alloués à Docker**. Les 13 technologies ne
peuvent pas tourner simultanément : les services sont regroupés en **profils** (`ingestion`, `streaming`, `batch`,
`ml`, `viz`, `governance`, `demo`) avec une limite mémoire par conteneur.

Une **image « plateforme » unique** (Airflow 2.9 + Java 17 + environnement Python isolé contenant PySpark,
Delta, Great Expectations et MLflow) sert à trois services (Airflow, streaming, MLflow) : un seul build, et des jobs
Spark exécutés directement par Airflow. Les JARs (Delta, Kafka, XML, JDBC) sont intégrés à l'image : aucun
téléchargement au lancement d'un job.

Sécurité : ports liés à `127.0.0.1`, secrets dans `.env` (non versionné), un utilisateur PostgreSQL par service.

## 5. Ingestion : NiFi et Kafka

Le flux NiFi est **déployé par code** (`nifi/deploy_flow.py`, API REST) : il est reproductible et versionné.

**Groupe « Temps réel »** : `InvokeHTTP` (toutes les 10 min, colonnes sélectionnées = minimisation) →
`SplitJson` (1 FlowFile par station) → `EvaluateJsonPath` (id station) → `PublishKafka_2_6` (clé = id, gzip,
acks=all, nouvel essai en cas d'échec). Résultat mesuré : 9 847 messages par cycle, répartis sur 3 partitions.

**Groupe « Historique »** : `GenerateFlowFile` (années 2024 → année courante, déclenché par Airflow en
`RUN_ONCE`) → `SplitText` → `ExtractText` → `InvokeHTTP` → `UnpackContent` → `PutFile` vers
`/data/landing/historique/annee=AAAA/`.

## 6. Lakehouse Delta : couches Bronze, Silver, Gold

| Couche | Contenu | Volume |
|--------|---------|--------|
| **Bronze** | `prix_historique` : relevés XML bruts (texte), partitionnés par année, réécriture atomique par `replaceWhere` | 15 156 732 lignes |
| | `prix_temps_reel` : messages Kafka bruts + offset/partition, écriture idempotente (`txnAppId`/`txnVersion`) | ~10 000 / cycle |
| **Silver** | `prix` : typé, nettoyé, dédoublonné | 15 142 205 lignes |
| | `stations` : référentiel enrichi (département, région via code postal, Corse 2A/2B) | 15 109 stations |
| | `prix_temps_reel`, `prix_actuels_rt` (MERGE à chaque micro-batch), `quarantaine_prix` | |
| **Gold** | `dim_station`, `dim_carburant`, `dim_temps`, `fait_prix_jour` | 13 088 425 faits |
| | `cube_prix`, `prix_actuels`, `evolution_nationale_jour`, `prix_jour_departement` | 57 169 cellules de cube |
| | `features_hausse_24h`, `predictions_hausse_24h` | 4 808 668 lignes ML |

Règles de nettoyage Silver : prix en millièmes convertis en euros, horodatage invalide, prix hors
[0,30 € ; 4,00 €], carburant inconnu, date future → **quarantaine** avec motif (18 lignes rejetées).
Dédoublonnage sur (station, carburant, horodatage).

**Streaming** : chaque micro-batch (30 s) écrit Bronze, parse le JSON en une ligne par carburant, détecte les
changements de prix par comparaison avec l'état courant (hausse / baisse), met à jour Silver par `MERGE`, puis
publie l'état courant, les changements et des métriques (latence, volumes) dans PostgreSQL.

## 7. Qualité des données avec Great Expectations

Trois suites, exécutées à chaque chargement (`jobs/common/quality.py`) :

| Suite | Attentes | Type |
|-------|----------|------|
| Entrée (Bronze typé) | non-nullité, prix dans les bornes (mostly 99,5 %), carburant dans la liste, code postal à 5 chiffres, latitude/longitude en France | **mesure** des anomalies de la source |
| Sortie (Silver prix) | non-nullité, bornes strictes, unicité (station, carburant, horodatage), volume minimal | **bloquante** |
| Référentiel stations | unicité de l'id, département renseigné, région renseignée (mostly 99 %) | bloquante (unicité) |

Chaque résultat est historisé (Delta `monitoring/qualite_resultats` + PostgreSQL) et affiché dans Grafana.
Une attente bloquante en échec lève une exception : la tâche Airflow échoue et rien n'est publié en Gold.
Ce mécanisme a d'ailleurs été déclenché pendant le développement (voir § 13).

Résultat : **17/17 attentes respectées** ; 18 prix aberrants détectés en entrée et mis en quarantaine.

## 8. Cube analytique Spark SQL

```sql
SELECT s.region, s.departement, f.carburant, t.annee, t.annee_mois,
       ROUND(AVG(f.prix_moyen), 4) AS prix_moyen, MIN(f.prix_min) AS prix_min, MAX(f.prix_max) AS prix_max,
       SUM(f.nb_releves) AS nb_releves, approx_count_distinct(f.station_id) AS nb_stations,
       GROUPING(s.region) AS g_region, ...
FROM fait_prix_jour f JOIN dim_station s ON ... JOIN dim_temps t ON ...
GROUP BY CUBE(s.region, s.departement, f.carburant), ROLLUP(t.annee, t.annee_mois)
```

`CUBE` produit toutes les combinaisons de la géographie et du carburant ; `ROLLUP` respecte la hiérarchie
temporelle (total → année → mois). La colonne `niveau` (ex. « région × carburant × année ») permet de
sélectionner directement le bon niveau d'agrégation dans Superset. **57 169 cellules**.

Exemple (prix moyen national, niveau « carburant × année ») :

| Carburant | 2024 | 2025 | 2026 |
|-----------|------|------|------|
| Gazole | 1,720 € | 1,650 € | 2,076 € |
| E10 | 1,803 € | 1,715 € | 1,949 € |
| SP98 | 1,899 € | 1,817 € | 2,032 € |

## 9. Machine learning : prévision des hausses à 24 h

### 9.1 Formulation
Classification binaire. Chaque jour à 12 h, on prend une « photo » de chaque couple station × carburant
(Gazole, E10, SP98, SP95) : **cible = 1 si un prix strictement supérieur est publié dans les 24 h suivantes**.

La difficulté principale est d'**éviter les fuites de données** : toutes les variables sont calculées
uniquement à partir des relevés connus avant l'instant de la photo. La jointure « as-of » (dernier prix connu à
l'instant t) est réalisée en éclatant chaque intervalle de validité d'un prix sur les jours qu'il couvre, ce qui
évite une jointure par intervalle très coûteuse.

### 9.2 Variables (16 + carburant)

| Famille | Variables |
|---------|-----------|
| Station | prix, dernière variation, heures depuis la dernière mise à jour, nb de changements (7 j), nb de hausses (7 j, 30 j), écart à sa moyenne 7 j |
| Contexte local | écart à la moyenne du département, rang dans le département, % de stations du département ayant augmenté sur 24 h, tendance départementale 3 j |
| Contexte national | écart à la moyenne nationale, tendance nationale 7 j, % de hausses nationales sur 24 h |
| Calendrier / type | jour de la semaine, autoroute, carburant (one-hot) |

### 9.3 Protocole
- Jeu : 4 808 668 photos sur 180 jours ; taux de hausse 11,8 % (classes déséquilibrées → pondération).
- Découpage **temporel** : les 30 derniers jours en test (jamais de futur dans l'apprentissage).
- Apprentissage sur un échantillon de 1 M de lignes.
- Métrique principale : **AUC-PR** (adaptée aux classes déséquilibrées), plus AUC-ROC, précision, rappel, F1.

### 9.4 Résultats (MLflow, expérience `observatoire_hausse_prix_24h`)

Jeu de test : 815 415 photos (30 derniers jours), dont **5,7 % de hausses** — une prédiction au hasard aurait
donc une AUC-PR ≈ 0,057.

| Modèle | AUC-ROC | AUC-PR | Précision | Rappel | F1 | Exactitude |
|--------|---------|--------|-----------|--------|----|------------|
| Régression logistique (référence) | 0,796 | 0,184 | 20,8 % | 38,4 % | 0,270 | 88,1 % |
| **Forêt aléatoire (60 arbres, profondeur 10)** | **0,839** | **0,228** | **20,9 %** | **61,4 %** | **0,312** | 84,5 % |
| Gradient boosting (40 itérations, profondeur 6) | 0,835 | 0,216 | 19,6 % | 62,3 % | 0,298 | 83,2 % |

**Modèle retenu : forêt aléatoire** (meilleure AUC-PR), soit **4 fois mieux que le hasard**. Elle détecte
61 % des hausses réelles ; une alerte sur cinq correspond à une vraie hausse. Pour un automobiliste, c'est
un bon compromis : une fausse alerte coûte peu (faire le plein un peu plus tôt), une hausse manquée coûte plus.

Matrice de confusion (test) : VP = 28 617 · FP = 108 429 · FN = 18 017 · VN = 660 352.

Variables les plus importantes (forêt aléatoire) :

| Rang | Variable | Importance | Interprétation |
|------|----------|------------|----------------|
| 1 | nb_hausses_7j | 0,186 | une station qui augmente souvent continue d'augmenter |
| 2 | pct_hausses_nat_24h | 0,150 | les hausses arrivent par « vagues » nationales |
| 3 | jour_semaine | 0,113 | les hausses se concentrent sur certains jours |
| 4 | nb_hausses_30j | 0,086 | comportement de la station sur le mois |
| 5 | pct_hausses_dept_24h | 0,064 | contagion locale entre stations concurrentes |
| 6 | rang_pct_dept | 0,056 | une station moins chère que ses voisines a plus de marge pour monter |

Limites : le modèle ne connaît pas les causes externes (cours du pétrole, taxes) ; il apprend uniquement
les dynamiques observées dans les prix.

### 9.5 Mise en production
Le meilleur modèle est enregistré dans le **registre MLflow** (`prevision_hausse_prix_24h`, alias
`production`) et copié dans le lakehouse (secours si MLflow est indisponible). Le DAG horaire recalcule les
variables sur l'état courant des prix et publie les probabilités dans `gold.predictions_hausse_24h`.
Le réentraînement est hebdomadaire (le lundi).

## 10. Orchestration avec Airflow

| DAG | Planification | Tâches |
|-----|---------------|--------|
| `observatoire_chaine_batch` | tous les jours à 5 h 30 | vérifier les sources → déclencher NiFi → attendre la landing → Bronze → Silver + qualité → Gold + cube → variables ML → réentraînement (lundi) → prédiction → catalogue OpenMetadata |
| `observatoire_prediction_horaire` | toutes les heures | contrôle de fraîcheur du flux temps réel (alerte si > 30 min) → prédiction |
| `observatoire_maintenance` | dimanche 3 h | OPTIMIZE (compactage des petits fichiers du streaming) + VACUUM (7 jours) |

Bonnes pratiques : capteur en mode `reschedule` (ne bloque pas de slot), mode incrémental (seule l'année
courante et les années manquantes sont retraitées), téléchargement de secours si NiFi est arrêté, branche
conditionnelle pour l'entraînement, tâches idempotentes (relance sans doublon).

### 10.1 Tests automatiques et intégration continue

Le dépôt contient 12 tests `pytest` (dossier `tests/`) qui vérifient les transformations critiques sur de
petits jeux de données construits à la main :

| Test | Ce qui est vérifié |
|------|--------------------|
| `test_silver` | prix en millièmes convertis en euros, deux formats de date, coordonnées GPS |
| `test_streaming` | message JSON de l'API → une ligne par carburant, horodatage interprété en heure de Paris |
| `test_departements` | 96 départements, Corse 2A / 2B déduite du code postal |
| `test_features` | photo quotidienne, cible « hausse dans les 24 h », **absence de fuite de données** (le prix futur n'est jamais visible à l'instant de la photo) |
| `test_dags` | les 3 DAG se chargent sans erreur, ordre Bronze → Silver → Gold, branche d'entraînement |

Le workflow GitHub Actions `.github/workflows/ci.yml` relance ces tests à chaque `push`, avec une analyse
statique (`ruff`) et la validation du fichier Docker Compose.

## 11. Restitution : Superset et Grafana

**Superset** (dashboard construit par code, `superset/build_dashboard.py`) — 3 onglets, 1 par besoin :
1. *Où faire le plein maintenant ?* — prix moyens Gazole / E10 / SP98, 25 stations les moins chères,
   carte de France par département, comparaison par région ;
2. *Prévision des hausses à 24 h* — part de stations à risque, stations au plus fort risque, carte du risque ;
3. *Analyse historique* — évolution hebdomadaire depuis 2024, tableau croisé région × année issu du cube,
   prix mensuels, départements les plus chers, écart entre départements.
Filtres natifs « Carburant » et « Région ». Compte `analyste` en lecture seule.

**Grafana** (provisionné par code) — écran de suivi temps réel rafraîchi chaque minute : fraîcheur du dernier
micro-batch (vert / orange / rouge), stations actives, hausses et baisses sur 24 h, top 15 des stations les moins
chères, carte des prix, prix moyen national, débit du flux, derniers changements, résultats Great Expectations.

## 12. Gouvernance : OpenMetadata, sécurité, RGPD

Le script `governance/openmetadata_catalogue.py` alimente OpenMetadata :
- services Kafka, lakehouse Delta, PostgreSQL, pipelines NiFi et Airflow ;
- **schémas réels** lus automatiquement (journal `_delta_log` des tables Delta, `information_schema` PostgreSQL) ;
- descriptions des tables et colonnes, glossaire métier, équipe propriétaire ;
- classifications `Couche` (Bronze/Silver/Gold/Service) et `RGPD` (DonneePublique/DonneeTechnique/DonneePersonnelle) ;
- **lignage de bout en bout** : topic Kafka → Bronze → Silver → Gold → tables PostgreSQL.

RGPD et sécurité : voir `governance/RGPD_et_securite.md`. En résumé, **aucune donnée personnelle** n'est traitée
dans les données métier (stations = établissements commerciaux, données publiques) ; les seules données
personnelles sont les comptes de la plateforme. Mesures : minimisation, durées de conservation (Kafka 7 j,
VACUUM 7 j), moindre privilège (comptes PostgreSQL dédiés, lecture seule pour la restitution, rôle Gamma),
secrets hors du code, ports locaux uniquement, mot de passe par défaut d'OpenMetadata remplacé.

## 13. Difficultés rencontrées et solutions

| Difficulté | Solution |
|------------|----------|
| 8 Go de mémoire pour 13 technologies | Profils Docker Compose, limites mémoire, image plateforme partagée, PostgreSQL mutualisé |
| Horodatages de l'API marqués UTC mais en heure de Paris | Détecté en comparant avec le XML brut ; interprétation en `Europe/Paris` |
| Droits d'écriture NiFi sur la landing zone | Conteneur d'initialisation des volumes ; échecs d'écriture renvoyés en nouvel essai |
| Great Expectations a bloqué la chaîne (unicité « en échec » avec 0 anomalie) | Diagnostic : PySpark 3.5 importe `distutils`, supprimé de Python 3.12 → ajout de `setuptools` |
| MLflow 2.19 incompatible avec SQLAlchemy 2.1 | Version de SQLAlchemy fixée en 2.0.x |
| Inférence de schéma sur 1,1 Go de XML | Schéma explicite fourni à spark-xml |
| Fuite de données possible dans le ML | Variables calculées uniquement sur les événements connus à l'instant t, découpage temporel |

## 14. Bilan et perspectives

La plateforme répond aux trois besoins avec une chaîne complète, automatisée et documentée : 15 millions de
relevés historiques et un flux temps réel de ~10 000 stations toutes les 10 minutes.

Perspectives :
- passage en production : TLS, authentification NiFi/Kafka (SASL), coffre-fort de secrets ;
- stockage objet (MinIO/S3) et cluster Spark pour passer à l'échelle ;
- variables externes pour le ML (cours du Brent, taux de change, jours fériés, vacances scolaires) ;
- alertes utilisateur (« prévenez-moi quand le Gazole passe sous X € près de chez moi ») ;
- suivi de la dérive du modèle à partir de l'historique des prédictions.

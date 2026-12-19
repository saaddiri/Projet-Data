# Observatoire des prix des carburants en temps réel

**Projet Processus Décisionnel Big Data — EMSI — 2026-2027**
Trinôme : Saad DIRI · Sara NAIM · Aicha ELHAMAOUI
Professeure : Lamia KARIM

---

## 1. Problématique et besoins métier

Le prix des carburants varie fortement d'une station à l'autre et d'un jour à l'autre. Les stations françaises
ont l'obligation de déclarer chaque changement de prix sur prix-carburants.gouv.fr, et ces données sont publiées
en open data. Un automobiliste ou un gestionnaire de flotte dispose donc de l'information, mais sous une forme
inexploitable : un flux brut de près de 10 000 stations et des archives de plusieurs centaines de mégaoctets.

**Problématique : comment transformer ces déclarations en une aide à la décision disponible en continu, qui dise
où faire le plein maintenant, s'il faut le faire avant demain, et comment les prix évoluent sur le long terme ?**

| Besoin | Question de décision | Réponse apportée | Indicateur |
|--------|----------|------------------|------------|
| B1 | Où faire le plein au meilleur prix **maintenant** ? | Prix rafraîchis toutes les 10 minutes, classement des stations | Prix courant, écart au département |
| B2 | Le prix d'une station va-t-il **augmenter dans les 24 h** ? | Modèle de classification Spark MLlib, recalculé chaque heure | Probabilité de hausse |
| B3 | Comment les prix ont-ils évolué depuis 2024 ? | Cube Spark SQL (région × département × carburant × temps) | Prix moyen, minimum, maximum |

Le sujet réunit les conditions demandées : des données réelles et volumineuses (plus de 15 millions de relevés),
un traitement par lots et un traitement en temps réel, une question prédictive, et une exécution complète sur un
poste local avec Docker Compose.

Répartition des rôles dans le trinôme :

| Membre | Volet | Contenu |
|--------|-------|---------|
| Saad DIRI | Ingestion, lakehouse et qualité | NiFi, Kafka, Spark Streaming, tables Bronze et Silver, Great Expectations |
| Aicha ELHAMAOUI | Analytics et ML | Gold, cube Spark SQL, réconciliation Lambda, variables, Spark MLlib, MLflow |
| Sara NAIM | Orchestration, visualisation et gouvernance | Airflow, maintenance Delta, Superset, Grafana, OpenMetadata, comptes PostgreSQL, RGPD |

## 2. Sources de données

| Source | Format | Fréquence | Volume | Chemin |
|--------|--------|-----------|--------|--------|
| API Opendatasoft « flux instantané v2 » (data.economie.gouv.fr) | JSON | 10 min | 9 847 stations, 8,6 Mo par appel | Temps réel |
| Archives annuelles 2024, 2025, 2026 (donnees.roulez-eco.fr) | ZIP → XML (ISO-8859-1) | annuelle / quotidienne | 1,13 Go de XML, 15,17 M de relevés | Batch |

Chaque station (`pdv`) possède un identifiant, des coordonnées (×100 000), un code postal, une adresse, des services
et une liste de prix (`nom`, `id`, `maj`, `valeur`). Six carburants : Gazole, SP95, E85, GPLc, E10, SP98.

**Point d'attention découvert lors du cadrage** : l'API indique `+00:00` sur les horodatages alors qu'il s'agit en
réalité de l'heure légale de Paris (identique au flux XML brut). Les horodatages sont donc interprétés en
`Europe/Paris`, sinon tous les prix auraient été décalés d'une heure.

Licence : Licence Ouverte / Open Licence v2.0 (Etalab).

## 3. Architecture

### 3.1 Vue d'ensemble

L'architecture est de type **Lambda**, organisée en **médaillon** (Bronze, Silver, Gold) sur Delta Lake. La
figure 1 montre les composants, les flux et les couches.

![Figure 1 : schéma d'architecture (composants, flux et couches)](images/archi.png)

- Le **chemin batch** détient l'historique complet depuis 2024. Chaque nuit, il retraite l'année en cours à partir
  de l'archive officielle ; les années closes ne sont chargées qu'une fois.
- Le **chemin temps réel** intègre les prix publiés toutes les 10 minutes.
- La **couche Gold** réconcilie les deux chemins, puis les résultats sont publiés dans PostgreSQL.

### 3.2 Pourquoi Lambda plutôt que Kappa ?

Une architecture Kappa n'a qu'un seul chemin : tout passe par le flux, et l'historique se reconstruit en rejouant
ce flux. Elle est plus simple, puisqu'elle n'a qu'un code à maintenir. Nous l'avons écartée pour trois raisons
qui tiennent aux sources elles-mêmes :

| Critère | Constat sur nos données | Conséquence |
|---------|-------------------------|-------------|
| Nature de l'historique | Il existe sous forme d'archives XML annuelles (1,13 Go), pas sous forme de flux | Le faire transiter par Kafka n'apporterait rien |
| Contenu de l'API | Elle donne l'état courant : un prix modifié deux fois entre deux appels n'y apparaît qu'une fois | Le flux seul peut manquer des relevés, l'archive les conserve |
| Rejeu | Kafka conserve 7 jours, l'apprentissage et le cube ont besoin de mois ou d'années | Un rejeu complet depuis Kafka est impossible |

L'archive est donc la **référence** et le flux apporte la **fraîcheur** : c'est exactement le partage des rôles
de l'architecture Lambda.

### 3.3 Réconciliation des deux chemins dans Gold

La règle est la suivante : **le batch fait foi**. Un relevé du temps réel n'est gardé que s'il n'existe pas déjà
dans le batch pour la même station, le même carburant et le même horodatage. Le temps réel comble ainsi les
heures que l'archive ne contient pas encore, puis s'efface dès que le batch l'a rattrapé.

```python
def fusionner(batch, temps_reel):
    debut = temps_reel.agg(F.min("maj_ts")).first()[0]
    deja = batch.where(F.col("maj_ts") >= F.lit(debut)).select(*CLE)
    return batch.unionByName(
        temps_reel.dropDuplicates(CLE).join(deja, CLE, "left_anti").select(*batch.columns))
```

Cette réconciliation est **mesurée à chaque exécution** (table `gold/reconciliation_lambda`, publiée dans
`monitoring.reconciliation_lambda`). Résultat de la dernière exécution :

| Mesure (19 décembre 2026) | Valeur | Lecture |
|---------------------------|--------|---------|
| Relevés présents dans les deux chemins | 35 331 | base de comparaison |
| dont prix identique | 35 331 (100 %) | les deux codes donnent le même résultat |
| Relevés apportés par le temps réel seul | 9 571 | prix plus récents que la dernière archive |
| Relevés de l'archive manqués par le flux | 35 | prix modifiés entre deux appels de l'API |

La dernière mesure porte sur la période commune : du démarrage du flux (18 décembre, 14 h 22) à la fin de l'archive
disponible (18 décembre, 23 h 59). Les deux chemins concordent donc, et chacun apporte ce que l'autre n'a pas : le
temps réel la fraîcheur, le batch les quelques relevés que le flux ne peut pas voir. L'effet est visible dans la
table des prix courants : 9 473 prix y proviennent du temps réel et 29 848 de l'historique.

### 3.4 Le risque de la duplication de logique, et son traitement

Le défaut connu de Lambda est d'écrire deux fois la même règle métier, une fois par chemin, avec le risque que
les deux versions divergent. Les règles sont donc regroupées dans des modules partagés (`jobs/common/`) :

| Règle métier | Écrite une seule fois dans | Utilisée par |
|--------------|----------------------------|--------------|
| Bornes de prix, chemins des tables | `config.py` | batch et streaming |
| Fuseau horaire de Paris, écriture dans l'entrepôt | `spark.py` | batch et streaming |
| Contrôles Great Expectations | `quality.py` | batch et streaming |
| Réconciliation des deux chemins | `service.py` | Gold, entraînement, prédiction |
| Calcul des variables du modèle | `features.py` | entraînement et prédiction |

La lecture reste propre à chaque chemin, car les formats diffèrent : XML d'un côté, JSON de l'autre. Le
rattachement au département aussi : l'API le fournit, alors que l'archive oblige à le déduire du code postal.
Le risque n'était pas théorique : un écart entre les variables calculées à l'entraînement et en production est
apparu pendant le projet. Il est décrit au § 13.

### 3.5 Limites du choix

- Deux chemins à exploiter et à surveiller au lieu d'un, sur une machine limitée en mémoire.
- Un changement de prix capté uniquement par le flux n'est confirmé que la nuit suivante.
- Si la source cessait de publier ses archives, il faudrait basculer vers Kappa, avec une rétention longue.

### 3.6 Choix technologiques

| Technologie | Rôle dans le projet | Raison du choix |
|-------------|---------------------|-----------------|
| Apache NiFi 1.28 | Appel de l'API, découpage, publication ; archives | Flux visuel, reprise sur erreur intégrée |
| Apache Kafka (KRaft) | Topic à 3 partitions, rétention 7 jours | Découple la collecte du traitement, permet le rejeu |
| Apache Spark 3.5 | Streaming et batch | Un seul moteur pour les deux chemins, SQL et ML |
| Delta Lake 3.3 | Stockage des 3 couches | Transactions ACID, MERGE, historique des versions |
| Great Expectations 1.5 | Contrôles de qualité | Règles lisibles, résultats historisés |
| Spark MLlib et MLflow 2.19 | Modèles, suivi, registre | Intégration native à Spark, versions traçables |
| Apache Airflow 2.9 | 3 DAG | Dépendances, reprises, planification |
| Superset 4.1 et Grafana 11.4 | Métier et surveillance | Analyse d'un côté, rafraîchissement court de l'autre |
| OpenMetadata 2.1 | Catalogue, lignage, RGPD | Alimenté par script, classification incluse |
| Docker Compose | 15 services en profils | Démarrage reproductible en local |

Delta Lake a été préféré à Iceberg pour son intégration directe avec Spark Structured Streaming et ses écritures
idempotentes par identifiant de lot. NiFi a été préféré à Debezium car la source est une API et des fichiers,
non une base de données dont on suivrait le journal.

**Pourquoi une couche de service PostgreSQL ?** Superset et Grafana ne lisent pas nativement Delta Lake.
Plutôt que d'ajouter un Spark Thrift Server, gourmand en mémoire, les tables Gold et temps réel sont publiées
par JDBC dans un PostgreSQL `dwh`, avec un compte en lecture seule pour les outils de restitution.

## 4. Environnement Docker Compose

La machine de développement dispose de 15,4 Go de RAM dont **8 Go alloués à Docker**. Les 13 technologies ne
peuvent pas tourner simultanément : les services sont regroupés en **profils** (`ingestion`, `streaming`, `batch`,
`ml`, `viz`, `governance`, `demo`, et `tools` pour l'interface Kafka, facultative) avec une limite mémoire par
conteneur.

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

![Figure 2 : flux NiFi temps réel, de l'API à Kafka](images/nifi.png)

## 6. Lakehouse Delta : couches Bronze, Silver, Gold

| Couche | Contenu | Volume |
|--------|---------|--------|
| **Bronze** | `prix_historique` : relevés XML bruts (texte), partitionnés par année, réécriture atomique par `replaceWhere` | 15 172 921 lignes |
| | `prix_temps_reel` : messages Kafka bruts + offset/partition, écriture idempotente (`txnAppId`/`txnVersion`) | ~10 000 / cycle |
| **Silver** | `prix` : typé, nettoyé, dédoublonné | 15 158 394 lignes |
| | `stations` : référentiel enrichi (département, région via code postal, Corse 2A/2B) | 15 110 stations |
| | `prix_temps_reel`, `prix_actuels_rt` (MERGE à chaque micro-batch), `quarantaine_prix` | |
| **Gold** | `dim_station`, `dim_carburant`, `dim_temps`, `fait_prix_jour` | 13 098 268 faits |
| | `cube_prix`, `prix_actuels`, `evolution_nationale_jour`, `prix_jour_departement` | 57 169 cellules de cube |
| | `features_hausse_24h`, `predictions_hausse_24h` | 4 807 956 photos |

Règles de nettoyage Silver : prix en millièmes convertis en euros, horodatage invalide, prix hors
[0,30 € ; 4,00 €], carburant inconnu, date future → **quarantaine** avec motif (18 lignes rejetées).
Dédoublonnage sur (station, carburant, horodatage).

Conformément au principe du médaillon, **Bronze conserve tout sans perte** : les valeurs restent en texte, et
chaque ligne porte son origine et sa date d'arrivée (`fichier_source` et `ingestion_ts` pour le batch ; topic,
partition, offset, `kafka_ts` et `ingestion_ts` pour le flux). Une erreur de nettoyage peut donc toujours être
corrigée en repartant de Bronze.

**Streaming** : chaque micro-lot (30 s) écrit Bronze, transforme le JSON en une ligne par carburant, contrôle la
qualité, détecte les changements de prix par comparaison avec l'état courant, met à jour Silver par `MERGE`,
puis publie l'état courant, les changements et des métriques dans PostgreSQL. Les écritures supportent le rejeu
d'un lot interrompu : identifiant de lot pour Bronze, `MERGE` pour Silver, exclusion des changements déjà
publiés pour PostgreSQL.

Mesures depuis la mise en route (du 18 au 19 décembre 2026, 19 h 10 ; 106 micro-lots) :

| Mesure | Valeur |
|--------|--------|
| Messages traités | 807 400 |
| Changements de prix détectés | 6 242, sans doublon |
| Durée de traitement d'un micro-lot | médiane 39 s, moyenne 56 s |
| Prix hors bornes | 0 |

Ces mesures comprennent plusieurs redémarrages du poste. La moyenne dépasse la médiane à cause des lots traités pendant
que la chaîne batch occupait la machine ; le plus long a duré un peu plus de 7 minutes. Après chaque redémarrage, le
flux a repris là où il s'était arrêté.

## 7. Qualité des données avec Great Expectations

Les contrôles s'appliquent **à l'entrée de Silver, sur les deux chemins**, puis à la sortie du batch
(`jobs/common/quality.py`) :

| Suite | Règles | Contenu | Effet d'un échec |
|-------|--------|---------|------|
| Entrée Silver, batch | 8 | non-nullité, prix dans les bornes (99,5 %), carburant connu, code postal, latitude et longitude | mesure ; identifiants obligatoires bloquants |
| Entrée Silver, temps réel | 5 | mêmes règles, sur chaque micro-lot (hors coordonnées) | mesure, le flux continue |
| Sortie Silver | 6 | non-nullité, bornes strictes, unicité (station, carburant, horodatage), volume minimal | **bloquant** |
| Référentiel stations | 3 | unicité de l'identifiant, département, région (99 %) | bloquant (unicité) |

Dans tous les cas, une ligne dont le prix est hors bornes part en **quarantaine** avec son motif. Pour le flux,
le contrôle n'arrête pas le traitement : une interruption ferait perdre la fraîcheur, et le batch de la nuit
repasse de toute façon sur les mêmes données avec des règles bloquantes.

Chaque résultat est historisé (Delta `monitoring/qualite_resultats` et PostgreSQL) et affiché dans Grafana.
Une règle bloquante en échec lève une exception : la tâche Airflow échoue et rien n'est publié en Gold. Ce
mécanisme s'est d'ailleurs déclenché pendant le développement (§ 13).

Résultat du 19 décembre 2026 : **17 règles sur 17 respectées sur le batch, 5 sur 5 sur le flux**. Les 18 prix
aberrants rencontrés dans l'historique, tous de 2024, ont été isolés en quarantaine.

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
- Jeu : 4 808 668 photos sur 180 jours (entraînement du 18 décembre ; la table, recalculée depuis, en compte
  4 807 956) ; taux de hausse 11,8 % (classes déséquilibrées → pondération).
- Découpage **temporel** : les 30 derniers jours en test (jamais de futur dans l'apprentissage).
- Apprentissage sur un échantillon de 1 201 820 photos, antérieures au 16 novembre 2026.
- Métrique principale : **AUC-PR** (adaptée aux classes déséquilibrées), plus AUC-ROC, précision, rappel, F1.

### 9.4 Résultats (MLflow, expérience `observatoire_hausse_prix_24h`)

Jeu de test : 815 415 photos (30 derniers jours), dont **5,7 % de hausses** — une prédiction au hasard aurait
donc une AUC-PR ≈ 0,057.

| Modèle | AUC-ROC | AUC-PR | Précision | Rappel | F1 | Exactitude |
|--------|---------|--------|-----------|--------|----|------------|
| Régression logistique (référence) | 0,794 | 0,183 | 22,3 % | 30,4 % | 0,258 | 90,0 % |
| **Forêt aléatoire (60 arbres, profondeur 10)** | **0,832** | **0,221** | **21,3 %** | **54,3 %** | **0,306** | 85,9 % |
| Gradient boosting (40 itérations, profondeur 6) | 0,830 | 0,203 | 19,8 % | 56,4 % | 0,293 | 84,5 % |

**Modèle retenu : la forêt aléatoire**, qui a la meilleure AUC-PR, soit **3,9 fois mieux que le hasard**. Elle
détecte 54 % des hausses réelles, et environ une alerte sur cinq est suivie d'une hausse.

L'exactitude est trompeuse ici : un modèle qui répondrait toujours « pas de hausse » atteindrait 94,3 % sans rien
détecter. C'est pourquoi elle n'a pas servi à choisir.

| Forêt aléatoire, jeu de test | Hausse prévue | Pas de hausse prévue |
|------------------|---------------|----------------------|
| **Hausse réelle** | 25 333 | 21 301 |
| **Pas de hausse** | 93 548 | 675 233 |

**Lecture métier.** Une fausse alerte coûte peu (faire le plein un peu plus tôt), une hausse manquée coûte
davantage : un rappel plus élevé que la précision est donc acceptable. En revanche, avec quatre fausses alertes
sur cinq, la prévision doit être présentée comme un **signal de risque** et non comme une certitude. Le tableau de
bord affiche pour cette raison une probabilité et un classement.

![Figure 3 : le modèle en production dans MLflow, avec ses paramètres et ses mesures](images/mlflow.png)

Variables les plus importantes (forêt aléatoire) :

| Rang | Variable | Importance | Interprétation |
|------|----------|------------|----------------|
| 1 | nb_hausses_7j | 0,176 | une station qui augmente souvent continue d'augmenter |
| 2 | pct_hausses_nat_24h | 0,149 | les hausses arrivent par « vagues » nationales |
| 3 | nb_hausses_30j | 0,119 | comportement de fond de la station |
| 4 | jour_semaine | 0,113 | les hausses se concentrent sur certains jours |
| 5 | pct_hausses_dept_24h | 0,061 | contagion locale entre stations concurrentes |
| 6 | rang_pct_dept | 0,056 | une station moins chère que ses voisines a plus de marge pour monter |

**Limites du modèle.** Il ne connaît pas les causes externes (cours du pétrole, taxes) et n'apprend que la
dynamique des prix. Le taux de hausses passe de 11,8 % sur l'ensemble à 5,7 % sur la période de test : le
comportement du marché change dans le temps, ce qui justifie un réentraînement régulier. Enfin, les probabilités
sont issues d'un apprentissage pondéré : elles servent à classer les stations, pas à lire une fréquence exacte.

### 9.5 Mise en production
Le meilleur modèle est enregistré dans le **registre MLflow** (`prevision_hausse_prix_24h`, alias
`production`) et copié dans le lakehouse (secours si MLflow est indisponible). Le DAG horaire recalcule les
variables sur l'état courant des prix et publie les probabilités dans `gold.predictions_hausse_24h`.
Le réentraînement est hebdomadaire (le lundi).

Le meilleur des trois modèles d'un entraînement devient le modèle de production. Il n'est pas encore comparé à
celui qu'il remplace : c'est une amélioration identifiée (§ 14). La version 6 avait d'ailleurs une AUC-PR un peu
supérieure (0,236) à celle de la version 9 en service (0,221). La version 9 a été conservée car ses variables
sont calculées exactement de la même façon à l'entraînement et en production, ce qui n'était pas le cas avant.

## 10. Orchestration avec Airflow

| DAG | Planification | Tâches |
|-----|---------------|--------|
| `observatoire_chaine_batch` | tous les jours à 5 h 30 | vérifier les sources → déclencher NiFi → attendre la landing → Bronze → Silver + qualité → Gold + cube → variables ML → réentraînement (lundi) → prédiction → catalogue OpenMetadata |
| `observatoire_prediction_horaire` | toutes les heures | contrôle de fraîcheur du flux temps réel (alerte si > 30 min) → prédiction |
| `observatoire_maintenance` | dimanche 3 h | OPTIMIZE (compactage des petits fichiers du streaming) + VACUUM (7 jours) |

Bonnes pratiques : capteur en mode `reschedule` (ne bloque pas de slot), mode incrémental (seule l'année
courante et les années manquantes sont retraitées), téléchargement de secours si NiFi est arrêté, branche
conditionnelle pour l'entraînement, tâches idempotentes (relance sans doublon), réserve à une place (`pool`) qui
interdit deux traitements Spark simultanés sur une machine de 8 Go.

![Figure 4 : la chaîne complète dans Airflow](images/airflow.png)

### 10.1 Tests automatiques et intégration continue

Le dépôt contient 18 tests `pytest` (dossier `tests/`) qui vérifient les transformations critiques sur de
petits jeux de données construits à la main :

| Test | Ce qui est vérifié |
|------|--------------------|
| `test_silver` | prix en millièmes convertis en euros, deux formats de date, coordonnées GPS |
| `test_streaming` | message JSON de l'API → une ligne par carburant, horodatage interprété en heure de Paris |
| `test_departements` | 96 départements, Corse 2A / 2B déduite du code postal |
| `test_features` | photo quotidienne, cible « hausse dans les 24 h », **absence de fuite de données** (le prix futur n'est jamais visible à l'instant de la photo), variables identiques à l'entraînement et en production |
| `test_service` | réconciliation Lambda : aucun doublon, le batch fait foi, le temps réel comble les manques |
| `test_dags` | les 3 DAG se chargent sans erreur, ordre Bronze → Silver → Gold, branche d'entraînement |

Le code est publié sur GitHub : <https://github.com/saaddiri/Projet-Data>. À chaque `push`, un workflow GitHub Actions
(`.github/workflows/ci.yml`) relance ces 18 tests sur une machine neuve, avec une analyse statique (`ruff`) et la
validation du fichier Docker Compose. Au 19 décembre 2026, les trois contrôles réussissent. Les mêmes tests
s'exécutent aussi en local, dans l'image Docker du projet.

## 11. Restitution : Superset et Grafana

**Superset** (dashboard construit par code, `superset/build_dashboard.py`) — 3 onglets, 1 par besoin :
1. *Où faire le plein maintenant ?* — prix moyens Gazole / E10 / SP98, 25 stations les moins chères,
   carte de France par département, comparaison par région ;
2. *Prévision des hausses à 24 h* — part de stations à risque, stations au plus fort risque, carte du risque ;
3. *Analyse historique* — évolution hebdomadaire depuis 2024, tableau croisé région × année issu du cube,
   prix mensuels, départements les plus chers, écart entre départements.
Filtres natifs « Carburant » et « Région ». Compte `analyste` en lecture seule.

![Figure 5 : Superset, onglet « Où faire le plein maintenant ? »](images/superset1.png)

![Figure 6 : Superset, onglet « Prévision des hausses à 24 h »](images/superset2.png)

![Figure 7 : Superset, onglet « Analyse historique »](images/superset3.png)

**Grafana** (provisionné par code) — écran de suivi temps réel rafraîchi chaque minute : fraîcheur du dernier
micro-batch (vert / orange / rouge), stations actives, hausses et baisses sur 24 h, top 15 des stations les moins
chères, carte des prix, prix moyen national, débit du flux, derniers changements, résultats Great Expectations.

![Figure 8 : Grafana, surveillance du flux en temps réel](images/grafana.png)

## 12. Gouvernance : OpenMetadata, sécurité, RGPD

Le script `governance/openmetadata_catalogue.py` alimente OpenMetadata :
- services Kafka, lakehouse Delta, PostgreSQL, pipelines NiFi et Airflow ;
- **schémas réels** lus automatiquement (journal `_delta_log` des tables Delta, `information_schema` PostgreSQL) ;
- descriptions des tables et colonnes, glossaire métier, équipe propriétaire ;
- classifications `Couche` (Bronze/Silver/Gold/Service) et `RGPD` (DonneePublique/DonneeTechnique/DonneePersonnelle) ;
- **lignage de bout en bout** : topic Kafka → Bronze → Silver → Gold → tables PostgreSQL.

Au 19 décembre 2026, le catalogue décrit **34 tables** reliées par **26 liens de lignage**. La figure 9 montre le lignage
de la table de faits : les relevés temps réel et l'historique, chacun de Bronze à Silver, se rejoignent dans Gold, puis
alimentent l'entrepôt PostgreSQL.

![Figure 9 : OpenMetadata, lignage de la table de faits `fait_prix_jour`](images/openmetadata.png)

### 12.1 Analyse RGPD

| Donnée | Personnelle ? | Justification |
|--------|---------------|---------------|
| Identifiant, adresse et position d'une station | Non | Établissement commercial, information publique et obligatoire |
| Prix et horodatages | Non | Donnée économique publique |
| Comptes des outils (Airflow, Superset, Grafana, OpenMetadata) | **Oui** | Identifiants des membres et analystes |
| Journaux techniques | Indirectement | Peuvent contenir un identifiant de connexion |

**Cas limite** : une station tenue par un entrepreneur individuel pourrait rendre son adresse indirectement
identifiante. La donnée est publique par obligation légale, et le projet ne fait **aucun croisement** avec une
autre source permettant d'identifier une personne.

| Principe du RGPD | Mesure dans le projet |
|------------------|-----------------------|
| Minimisation | NiFi ne demande à l'API que les colonnes utiles |
| Finalité | Unique et documentée : information sur les prix et prévision des hausses |
| Conservation | Kafka 7 jours ; anciennes versions Delta supprimées après 7 jours |
| Confidentialité | Moindre privilège, secrets hors du code, accès local uniquement |
| Responsabilité | Catalogue avec propriétaire, classification RGPD et lignage ; registre simplifié des traitements |

Les données sont diffusées sous Licence Ouverte v2.0 (Etalab), qui impose de citer la source : « Ministère de
l'Économie, prix-carburants.gouv.fr ». Le registre complet figure dans `governance/RGPD_et_securite.md`.

### 12.2 Sécurité

| Mesure | Détail |
|--------|--------|
| Secrets | Dans `.env`, exclu de Git ; `.env.example` ne contient que des valeurs factices |
| Réseau | Tous les ports sont liés à `127.0.0.1` : rien n'est joignable depuis l'extérieur du poste |
| Bases de données | Un compte par service ; écriture réservée aux traitements, **lecture seule** pour Superset et Grafana |
| Accès métier | Compte `analyste` au rôle restreint, limité au tableau de bord |
| Comptes par défaut | Mot de passe administrateur d'OpenMetadata remplacé, inscriptions libres désactivées |

Limites connues de cet environnement local : pas de chiffrement TLS, NiFi sans authentification et Kafka en
clair. Ces choix ne sont acceptables que parce que rien n'est exposé hors du poste.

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
| **Variables différentes entre l'entraînement et la production** : seulement 0,2 % d'alertes en production | Les compteurs sur 30 jours partaient d'un historique tronqué. Ajout de 31 jours de préchauffage dans une fonction commune, et d'un test qui compare les deux calculs ; entre 6 et 8 % d'alertes ensuite |
| Arrêts par manque de mémoire dans Airflow (Silver, entraînement, maintenance) | Mémoire de Spark redimensionnée, un seul traitement à la fois, dépendances du modèle déclarées (MLflow lançait une seconde machine Java), caches vidés après chaque table |
| Tests réussis en local mais en échec sur GitHub | Les machines de GitHub sont à l'heure UTC et n'ont pas le JAR de Delta Lake : fuseau fixé dans les tests, JAR téléchargé par le workflow |
| DAG horaire et DAG de maintenance en pause à leur création | Découvert en vérifiant l'historique d'exécution ; DAG désormais actifs dès leur création |
| Changements de prix publiés deux fois après un redémarrage du flux au milieu d'un lot | Écriture rendue insensible au rejeu : les changements déjà publiés sont exclus |

## 14. Limites, bilan et perspectives

### 14.1 Limites

- **Recul limité** : le flux temps réel fonctionne depuis le 18 décembre 2026. Sa stabilité sur plusieurs semaines
  n'est pas démontrée.
- **Un seul poste** : Spark tourne en mode local et les services ne peuvent pas tous fonctionner ensemble
  (OpenMetadata est démarré séparément). Le passage à l'échelle n'a pas été mesuré.
- **Précision du modèle** : quatre alertes sur cinq ne sont pas suivies d'une hausse.
- **Fraîcheur dépendante de la source** : une station qui ne déclare pas ses prix reste affichée avec le dernier
  prix connu ; le tableau de bord montre donc la date de mise à jour.
- **Sécurité** de niveau « poste local » (§ 12.2).

### 14.2 Bilan

La plateforme répond aux trois besoins avec une chaîne complète et automatisée : plus de 15 millions de relevés
historiques, un flux de près de 10 000 stations toutes les 10 minutes, un cube, un modèle suivi et réentraîné,
deux tableaux de bord et un catalogue. Les deux chemins de l'architecture Lambda sont réconciliés par une règle
unique, testée et mesurée.

### 14.3 Perspectives

- Comparer automatiquement un nouveau modèle à celui en production avant de le remplacer, et suivre sa dérive.
- Ajouter des variables externes : cours du Brent, taux de change, jours fériés, vacances scolaires.
- Alerter l'utilisateur : « prévenez-moi quand le gazole passe sous tel prix près de chez moi ».
- Passer en production : stockage objet, cluster Spark, TLS, authentification et coffre-fort de secrets.

## Annexe : reproduire le projet

1. Récupérer le code : `git clone https://github.com/saaddiri/Projet-Data.git`.
2. Copier `.env.example` vers `.env` et choisir les mots de passe.
3. Construire puis démarrer les services par profil ; les commandes figurent dans le `README.md`. Ensuite, sous Windows,
   `scripts/1_Demarrer.cmd` relance les écrans principaux, `2_Catalogue.cmd` OpenMetadata et `3_Arreter.cmd` arrête tout.
4. Déployer le flux NiFi (`nifi/deploy_flow.py`), puis lancer le DAG `observatoire_chaine_batch`.
5. Pour examiner les données sans Docker, un échantillon réel de 100 stations est fourni dans `jeu_de_donnees/` ;
   `scripts/jeu_de_donnees.py` le régénère ou télécharge l'historique complet.

Le déroulé de la démonstration en direct est décrit dans `docs/demo_soutenance.md`.

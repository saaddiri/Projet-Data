# Gouvernance, sécurité et RGPD

Projet : Observatoire des prix des carburants en temps réel — EMSI 2026-2027

---

## 1. Analyse RGPD

### 1.1 Les données traitées contiennent-elles des données personnelles ?

| Donnée | Source | Personnelle ? | Justification |
|--------|--------|---------------|---------------|
| Identifiant, adresse, coordonnées GPS d'une station | prix-carburants.gouv.fr | **Non** | Il s'agit d'un établissement commercial exploité par une personne morale ; l'adresse est publique et réglementairement affichée. |
| Prix des carburants, horodatage | prix-carburants.gouv.fr | **Non** | Donnée économique publique (obligation de déclaration, arrêté du 12/12/2006). |
| Services, horaires de la station | prix-carburants.gouv.fr | **Non** | Informations commerciales publiques. |
| Comptes utilisateurs de la plateforme (Airflow, Superset, Grafana, OpenMetadata) | Interne | **Oui** (identifiant, e-mail) | Seules données personnelles du projet : comptes techniques en nombre limité. |
| Journaux techniques (logs, métriques) | Interne | **Indirectement** | Peuvent contenir un identifiant de connexion ; conservation limitée. |

**Cas limite** : une station tenue par un exploitant individuel (entrepreneur individuel) pourrait rendre l'adresse
indirectement identifiante. Les données restent publiques par obligation légale, et le projet n'effectue
**aucun croisement** avec d'autres sources permettant d'identifier une personne physique.

### 1.2 Base légale et licence
- Les données sources sont publiées en **open data** sous **Licence Ouverte / Open Licence v2.0 (Etalab)** :
  réutilisation libre, y compris commerciale, sous réserve de **mentionner la source** et la date de mise à jour.
  → Mention affichée dans le dashboard et le rapport : « Source : Ministère de l'Économie — prix-carburants.gouv.fr ».
- Comptes utilisateurs : base légale **intérêt légitime** (sécurité et traçabilité de l'accès à la plateforme).

### 1.3 Principes du RGPD appliqués

| Principe (art. 5 RGPD) | Mise en œuvre |
|------------------------|---------------|
| Minimisation | Le flux NiFi ne demande à l'API que les colonnes utiles (`select=`), aucun champ superflu. Comptes utilisateurs : identifiant seulement, e-mail fictif interne. |
| Limitation de la finalité | Finalité unique documentée : information sur les prix et prévision des hausses. |
| Limitation de la conservation | Kafka : 7 jours (`retention.ms`). Fichiers Delta obsolètes : supprimés après 7 jours (VACUUM hebdomadaire). Journaux Airflow : volume dédié, purgeable. |
| Intégrité et confidentialité | Voir § 2 (sécurité). |
| Responsabilité (accountability) | Catalogue OpenMetadata : chaque table a un propriétaire (équipe), une classification RGPD et son lignage. Ce document fait office de registre simplifié. |

### 1.4 Registre simplifié des traitements

| Traitement | Finalité | Données | Personnes concernées | Durée | Destinataires |
|------------|----------|---------|----------------------|-------|---------------|
| Collecte des prix | Observatoire des prix | Prix, stations | Aucune (personnes morales) | Illimitée (open data) | Utilisateurs du dashboard |
| Gestion des comptes | Contrôle d'accès | Identifiant, mot de passe haché | Membres du trinôme, analystes | Durée du projet | Administrateurs |
| Journalisation | Sécurité, exploitation | Identifiant, horodatage | Utilisateurs | 30 jours recommandés | Administrateurs |

### 1.5 Classification dans OpenMetadata
- `RGPD.DonneePublique` : toutes les tables métier (Bronze, Silver, Gold, entrepôt).
- `RGPD.DonneeTechnique` : `monitoring.*` (métriques, résultats qualité).
- `RGPD.DonneePersonnelle` : tag disponible, **aucune table concernée** dans ce projet.

---

## 2. Sécurité de la plateforme

| Mesure | Détail |
|--------|--------|
| **Secrets hors du code** | Tous les mots de passe sont dans `.env` (généré aléatoirement, exclu de Git par `.gitignore`) ; `.env.example` ne contient que des valeurs factices. |
| **Exposition réseau minimale** | Tous les ports Docker sont liés à `127.0.0.1` : aucun service n'est joignable depuis le réseau local. Les services communiquent sur le réseau Docker interne. |
| **Moindre privilège (bases)** | Un rôle PostgreSQL par service (`airflow`, `superset`, `openmetadata_user`). Entrepôt : `dwh_writer` (écriture, jobs Spark uniquement) et `dwh_reader` (**lecture seule**, Superset et Grafana). `REVOKE CREATE ON SCHEMA public`. |
| **Moindre privilège (Superset)** | Connexion avec `dwh_reader`, DML/CTAS désactivés. Utilisateur `analyste` (rôle Gamma) : accès au seul dashboard métier (`DASHBOARD_RBAC`). Pas d'accès anonyme. |
| **Grafana** | Inscription et accès anonyme désactivés, source de données en lecture seule, télémétrie désactivée. |
| **Airflow** | Configuration masquée dans l'interface (`EXPOSE_CONFIG=false`), variables chiffrées (clé Fernet), exemples désactivés. |
| **OpenMetadata** | Mot de passe administrateur par défaut remplacé automatiquement, auto-inscription désactivée. |
| **Qualité = sécurité des décisions** | Great Expectations bloque la publication si une règle critique échoue ; lignes invalides isolées en quarantaine. |
| **Traçabilité** | Lignage complet dans OpenMetadata, historique des versions Delta (time travel), runs MLflow, journaux Airflow. |
| **Télémétrie** | Désactivée pour Great Expectations et Grafana (pas d'envoi de données vers des tiers). |

### Limites connues (environnement local de démonstration)
- Pas de TLS (HTTP en local) : en production, placer un reverse proxy HTTPS (Traefik / Nginx) devant les interfaces.
- NiFi 1.28 sans authentification (accessible uniquement depuis la machine locale) : en production, activer HTTPS + LDAP/OIDC.
- Kafka en PLAINTEXT : en production, activer SASL/SCRAM + TLS et des ACL par topic.
- Secrets dans `.env` : en production, utiliser un coffre-fort (HashiCorp Vault, Docker secrets).

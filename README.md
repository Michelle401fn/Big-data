# TelecomBDA — Plateforme Big Data Télécom

Projet Big Data, ENSAM Meknès, ILSI 5A (encadrant : Pr. S. Amri).

TelecomBDA ingère des CDR (Call Detail Records) d'un opérateur télécom, calcule des indicateurs réseau et commerciaux, détecte les anomalies en temps réel et prédit le churn des clients. Les résultats sont visibles dans quatre dashboards Superset.

**Architecture Lambda :** Kafka → HDFS / Hive → Spark (batch, streaming, MLlib) → Spark Thrift Server → Superset, orchestré par Airflow.

| Sprint | Contenu |
|---|---|
| 1 | Infrastructure Docker (HDFS, Hive, Kafka, Spark), simulateur de CDR |
| 2 | Ingestion, tables Hive, jobs batch, requêtes HiveQL, optimisations |
| 3 | Streaming d'alertes, prédiction du churn, tests (107 tests, couverture 91 %) |
| 4 | Dashboards Superset, Airflow, intégration de bout en bout, rapport et soutenance |

## Sommaire

1. [Architecture](#architecture)
2. [Prérequis](#prérequis)
3. [Démarrage rapide](#démarrage-rapide)
4. [Interfaces](#interfaces)
5. [Pipeline pas à pas](#pipeline-pas-à-pas)
6. [Streaming temps réel](#streaming-temps-réel)
7. [Prédiction du churn](#prédiction-du-churn)
8. [Dashboards Superset](#dashboards-superset)
9. [Orchestration Airflow](#orchestration-airflow)
10. [Modèle de données Hive](#modèle-de-données-hive)
11. [Tests](#tests)
12. [Mesures de l'intégration de bout en bout](#mesures-de-lintégration-de-bout-en-bout)
13. [Problèmes fréquents](#problèmes-fréquents)
14. [Structure du dépôt](#structure-du-dépôt)
15. [Arrêt et remise à zéro](#arrêt-et-remise-à-zéro)

## Architecture

![Architecture Lambda de TelecomBDA](docs/architecture/architecture_lambda.png)

Déploiement des conteneurs Docker :

![Diagramme de déploiement](docs/architecture/architecture_deploiement.png)

Les schémas complets (dont les diagrammes de séquence) sont dans
[`docs/architecture/`](docs/architecture/) : `TelecomBDA_L2_Architecture.pdf` et la source modifiable
`TelecomBDA_L2_Architecture.drawio`.

### Choix techniques

| Composant | Version | Rôle |
|---|---|---|
| HDFS | 3.2.1 (images bde2020) | 1 NameNode + 2 DataNodes, facteur de réplication 2 |
| Hive | 2.3.2 (images bde2020) | Métastore PostgreSQL partagé avec Spark, tables externes Parquet |
| Spark | 3.5.1 standalone | 1 master + 2 workers (2 cœurs, 2 Go chacun), image maison avec Python 3.10 et connecteur Kafka |
| Kafka | 3.5 (Confluent 7.5.3) + ZooKeeper | 3 topics : `cdr-events` (6 partitions, 7 j), `billing-events` (3, 7 j, créé mais non exploité), `network-alerts` (3, 30 j) |
| Spark Thrift Server | 3.5.1 | Accès SQL rapide pour Superset (mode `local[2]`, 1 Go) |
| Superset | 4.0.2 | 4 dashboards, 39 graphiques |
| Airflow | 2.9.3 | 3 DAGs (SequentialExecutor, SQLite) |

Trois fichiers Docker Compose définissent 18 conteneurs ; 13 tournent en fonctionnement normal, les autres (Airflow,
Jupyter, Kafka UI, YARN ResourceManager et NodeManager) sont démarrés à la demande. Tous partagent le réseau `bigdata`.

## Prérequis

- Linux (Ubuntu), ou Windows 10/11 avec WSL2 et Docker Desktop. Docker Compose v2.
- **Mémoire :** 8 Go de RAM alloués à Docker au minimum, 12 à 14 Go recommandés pour la chaîne complète.
  Sous Windows : `.wslconfig` avec `memory=8GB` et `swap=4GB`.
- Python 3.10+ pour le simulateur (il tourne aussi dans le conteneur `spark-master`).
- Dataset Kaggle *Telco Customer Churn* : fichier `WA_Fn-UseC_-Telco-Customer-Churn.csv` à placer dans `./data/`
  (dossier ignoré par Git). Sans lui, le job de profil clients génère des données synthétiques.

## Démarrage rapide

**Linux / macOS**

```bash
docker compose build
docker compose up -d
./scripts/init_hdfs.sh          # arborescence HDFS et politiques de stockage
./scripts/create_topics.sh      # topics cdr-events, billing-events, network-alerts
docker exec spark-master spark-submit /opt/telecombda/scripts/smoke_test.py
```

**Windows (PowerShell)**

```powershell
docker compose build
docker compose up -d
.\scripts\init_hdfs.ps1
.\scripts\create_topics.ps1
docker exec spark-master spark-submit /opt/telecombda/scripts/smoke_test.py
```

Pour ajouter Superset et Airflow :

```bash
docker compose -f docker-compose.yml -f docker-compose.superset.yml -f docker-compose.airflow.yml up -d
```

Avant de lancer un job, vérifier que HDFS est sorti du mode sans échec (voir
[Problèmes fréquents](#problèmes-fréquents)) :

```bash
docker exec namenode hdfs dfsadmin -safemode get      # doit afficher : Safe mode is OFF
docker compose ps                                     # tous les conteneurs « Up »
```

Après un redémarrage de Docker : `docker compose restart hive-metastore hive-server` avant d'utiliser beeline
(HiveServer2 garde sinon une connexion HDFS cassée).

## Interfaces

| Service | URL | Identifiants |
|---|---|---|
| HDFS NameNode | http://localhost:9870 | |
| YARN ResourceManager | http://localhost:8088 | |
| Spark Master | http://localhost:8080 | |
| Spark Workers | http://localhost:8081 et http://localhost:8082 | |
| Kafka UI | http://localhost:8090 | |
| Jupyter | http://localhost:8888 | token `telecombda` |
| Airflow | http://localhost:8085 | admin / admin |
| Superset | http://localhost:8089 | admin / admin |
| Spark Thrift Server (JDBC) | `jdbc:hive2://localhost:10001` | |
| HiveServer2 (JDBC) | `jdbc:hive2://localhost:10000` | |

Ces identifiants sont ceux d'un environnement de développement local : à changer pour tout autre usage.

## Pipeline pas à pas

Toutes les commandes se lancent depuis la racine du dépôt. Chaque job accepte `--date AAAA-MM-JJ` ou `--all` ;
les DAGs Airflow passent la date explicitement, donc chaque tâche est rejouable sans doublon.

**1. Générer les CDR (backfill puis flux continu)**

```bash
docker exec spark-master python /opt/telecombda/simulator/cdr_simulator.py --help    # toutes les options
```

Le simulateur publie des CDR JSON dans `cdr-events` (environ 10 000/min en continu). Une partie des messages est
volontairement invalide pour exercer les règles de qualité.

**2. Ingérer Kafka vers HDFS**

```bash
docker exec spark-master spark-submit /opt/telecombda/jobs/job_cdr_ingestion.py
docker exec spark-master spark-submit /opt/telecombda/jobs/setup_cdr_raw.py          # crée telecom.cdr_raw (une fois)
docker exec spark-master spark-submit /opt/telecombda/jobs/repair_partitions.py      # rend les nouveaux jours visibles
```

L'ingestion valide chaque CDR (10 règles de qualité), écrit les valides en Parquet dans
`/data/raw/cdr/year=/month=/day=` et les rejetés, avec la raison du rejet, dans `/data/rejected/cdr`.

**3. Profil clients**

```bash
docker exec spark-master spark-submit /opt/telecombda/jobs/job_client_profile.py             # CSV Kaggle si présent, sinon synthétique
docker exec spark-master spark-submit /opt/telecombda/jobs/job_client_profile.py --synthetic
```

**4. Jobs batch**

```bash
docker exec spark-master spark-submit /opt/telecombda/jobs/job_daily_kpi.py --all
docker exec spark-master spark-submit /opt/telecombda/jobs/job_cell_analysis.py --all
docker exec spark-master spark-submit /opt/telecombda/jobs/job_top_clients.py --all
```

**5. Requêtes HiveQL d'analyse (Sprint 2)**

`queries/sprint2.hql` contient 14 requêtes : volume par heure et par zone, KPI, top clients, cellules en anomalie,
risque de churn.

```bash
./queries/run_sprint2.sh                                              # dates par défaut
JOUR=2026-11-20 SEMAINE=2026-11-16 DATE_SCORE=2026-11-22 ./queries/run_sprint2.sh
```

**6. Scoring du churn et dashboards** : voir les sections [Prédiction du churn](#prédiction-du-churn) et
[Dashboards Superset](#dashboards-superset).

## Streaming temps réel

Détection de 4 anomalies réseau avec alertes publiées sur Kafka `network-alerts` en moins de 5 s, puis archivées dans
la table Hive `telecom.realtime_alerts`.

| Règle | Seuil | Niveau | Anti-répétition |
|---|---|---|---|
| `CELL_OVERLOAD` | plus de 500 appels par minute sur une cellule | CRITIQUE | 60 s |
| `HIGH_FAILURE_RATE` | taux d'échec supérieur à 15 % sur 5 min glissantes, au moins 100 appels | ALERTE | 60 s |
| `DATA_PEAK` | plus de 1 To par heure et par zone | ALERTE | 600 s |
| `CALL_TIMEOUT` | appel d'une heure ou plus | INFO | aucune |

```bash
# Terminal 1 : détection (mode local et points de reprise sur disque local = faible latence)
docker exec -it spark-master spark-submit --master "local[3]" --driver-memory 2g \
  /opt/telecombda/jobs/job_stream_alerts.py --checkpoint-dir file:///tmp/stream_alerts

# Terminal 2 : simulateur avec pannes
docker exec -it spark-master python /opt/telecombda/simulator/cdr_simulator.py \
  --anomalies --anomaly-every 30 --anomaly-duration 90 --duration 300
```

Latence mesurée : 2,0 à 2,4 s en moyenne selon le type d'alerte, 4,3 s au maximum (cible du cahier des charges :
moins de 5 s). En mode cluster, les points de reprise HDFS sont trop lents sous Docker (5 à 55 s), d'où le mode local.

## Prédiction du churn

- **Entraînement :** `notebooks/03_churn_training.ipynb`. Quatre modèles MLlib (régression logistique, arbre de décision,
  Random Forest, GBT) avec validation croisée stratifiée à 5 plis. Fonctions réutilisables dans `jobs/churn_training.py`.

  Exécution complète (20 à 40 min), ou rapide (environ 4 à 10 min) avec `-e CHURN_QUICK=1` :

  ```bash
  docker exec -e CHURN_MASTER="local[3]" -w /opt/telecombda/notebooks jupyter \
    jupyter nbconvert --to notebook --execute --inplace --ExecutePreprocessor.timeout=3600 03_churn_training.ipynb
  # mode rapide : ajouter  -e CHURN_QUICK=1  à la commande docker exec
  ```

  Le notebook réécrit les figures de `docs/figures/` ; après un essai en mode rapide, les restaurer avec
  `git restore docs/figures/`.

- **Modèle :** `/data/models/churn_model_v1` et `churn_model_v1_meta` (seuil, colonnes d'entrée, métriques). L'historique
  des métriques est dans la table `telecom.churn_model_metrics`.
- **Scoring :** `job_churn_scoring.py` joint le profil client et applique le modèle (DAG `weekly_batch`, lundi 03 h).
  Niveaux de risque : ÉLEVÉ si p ≥ 0,70, MOYEN si p ≥ seuil du modèle, sinon FAIBLE.

  ```bash
  docker exec spark-master spark-submit /opt/telecombda/jobs/job_churn_scoring.py --date 2026-12-14
  ```

- **Résultats :** AUC 0,834, rappel 70,3 % et précision 80,4 % sur le segment ÉLEVÉ (Sprint 3,
  [docs/bilan_sprint3.md](docs/bilan_sprint3.md)). Lors de l'essai de bout en bout en mode rapide, la régression
  logistique est retenue avec une AUC de test de 0,831, un rappel de 0,711 et une précision de 0,537 (seuil 0,32).

## Dashboards Superset

```
tables Hive telecom.* ─► vues telecom.v_* ─► Spark Thrift Server (10001) ─► Superset (8089)
```

Superset interroge le Spark Thrift Server plutôt que HiveServer2 : avec Hive 2.3 chaque agrégation devient un job
MapReduce de 20 à 40 s, alors que Spark SQL répond en quelques secondes sur le même métastore.

```bash
docker compose -f docker-compose.yml -f docker-compose.superset.yml up -d spark-thrift superset
docker exec spark-master spark-submit /opt/telecombda/jobs/job_dashboard_marts.py       # revenus par zone, incidents
docker exec spark-master spark-submit /opt/telecombda/jobs/setup_dashboard_views.py     # 10 vues telecom.v_*
docker exec superset python /opt/telecombda/superset/build_dashboards.py               # (re)crée les 4 dashboards
```

Quatre dashboards : **Réseau**, **Commercial**, **Alertes**, **Churn (ML)**, soit 39 graphiques. Détail et choix de
conception : [docs/sprint4_dashboards.md](docs/sprint4_dashboards.md). Export importable :
`superset/telecombda_dashboards.zip` (*Tableaux de bord → Importer*).

Le démarrage de Superset peut redémarrer le NameNode : attendre la fin du mode sans échec avant de lancer
`job_dashboard_marts.py`.

## Orchestration Airflow

| DAG | Planification | Tâches |
|---|---|---|
| `cdr_ingestion_hourly` | toutes les heures (`0 * * * *`) | ingestion des CDR, puis réparation des partitions |
| `daily_batch` | tous les jours à 02 h | `daily_kpi`, puis `cell_analysis` (`--date {{ ds }}`) |
| `weekly_batch` | lundi à 03 h | `top_clients` (`--date {{ ds }}`), puis `churn_scoring` (`--date` = ds + 6 jours) |

Réglages : 2 reprises, délai de 2 min, `catchup=False`, une seule exécution à la fois. Le déclenchement manuel de
`weekly_batch` score donc à une date située dans le futur ; supprimer les partitions de scoring en trop si besoin.
Airflow utilise SQLite et le SequentialExecutor : suffisant ici, à remplacer par PostgreSQL et LocalExecutor ou
CeleryExecutor en production.

## Modèle de données Hive

Base `telecom`. Les tables sont **externes** (Parquet sur HDFS).

| Table | Contenu | Partition |
|---|---|---|
| `cdr_raw` | CDR validés | year / month / day |
| `cdr_daily_kpi`, `cdr_hourly_volume` | KPI par jour, volume par heure | `kpi_date` |
| `cell_performance` | performance et anomalies par cellule | date |
| `top_clients` | classement hebdomadaire des clients | semaine |
| `client_profile` | profil contractuel des clients | |
| `churn_predictions`, `churn_model_metrics` | scores de churn, historique des modèles | `score_date` |
| `realtime_alerts` | alertes archivées du streaming | `alert_date` |
| `client_home_zone`, `revenue_by_zone`, `network_incidents` | tables de synthèse des dashboards | |

Vues : `v_kpi_jour`, `v_volume_horaire`, `v_cellules`, `v_top_clients`, `v_clients`, `v_revenus_zone`, `v_alertes`,
`v_incidents`, `v_churn_scores`, `v_model_metrics`.

## Tests

Les tests tournent dans le conteneur `spark-master` avec une session Spark **locale et isolée** (métastore Derby,
dossiers temporaires) : ils ne touchent ni à HDFS ni aux vraies tables `telecom.*`, et un garde-fou arrête la suite si la
session n'est pas isolée.

```bash
docker exec spark-master pip install pytest pytest-cov      # une seule fois
docker exec -w /opt/telecombda spark-master python -m pytest --cov --cov-report=term-missing
```

Couverture mesurée sur `jobs/` et `simulator/` (`benchmark_optimisations.py` exclu : outil de mesure). Fin du
Sprint 4 : **117 tests, couverture 92 %**.

## Mesures de l'intégration de bout en bout

Scénario complet rejoué depuis zéro le 23/12/2026 sur un poste Linux de 14 Go de RAM. Tableaux complets dans
[docs/mesures_e2e.md](docs/mesures_e2e.md).

| Étape | Résultat | Durée |
|---|---|---|
| Backfill de 1 000 000 CDR vers Kafka | 10 094 invalides injectés, 0 erreur | 315 s |
| Ingestion Kafka vers HDFS | 989 906 valides, 10 094 rejetés (1,01 %), 0 doublon | 117 s |
| `daily_kpi` / `cell_analysis` / `top_clients` | 30 jours / 15 000 cellules / 1 200 lignes | 34 s / 39 s / 30 s |
| Entraînement du churn (mode rapide) | AUC test 0,831 | 3 min 30 s |
| Scoring du churn | 7 043 clients | 38 s |
| Streaming (15 min, 150 000 CDR) | 35 alertes, latence moyenne 2,0 à 2,4 s, maximum 4,3 s | |
| Dashboards | 10 vues, 4 dashboards, 39 graphiques | environ 60 s |

## Problèmes fréquents

| Symptôme | Cause et remède |
|---|---|
| Un job échoue avec « Name node is in safe mode » | Le NameNode vient de redémarrer. Attendre que `hdfs dfsadmin -safemode get` affiche `OFF`, puis relancer le job. |
| `TRUNCATE` ne fonctionne pas sur une table | Les tables sont externes. Supprimer les dossiers de partition avec `hdfs dfs -rm -r`, puis `MSCK REPAIR TABLE telecom.<table> SYNC PARTITIONS`. |
| Des partitions vides ou en trop apparaissent | Un job lancé avec `--date` sur un jour sans donnée crée une partition vide. La supprimer comme ci-dessus. |
| `spark-sql` ne trouve pas une table | Préfixer le nom par la base : `telecom.<table>`. |
| Beeline échoue après un redémarrage de Docker | `docker compose restart hive-metastore hive-server`. |
| Superset affiche « Accès refusé » | Se connecter avec admin / admin. |
| Avertissements Airflow sur SQLite ou SequentialExecutor | Normaux dans cette configuration (voir Orchestration). |

## Structure du dépôt

```
config/        configuration Hadoop, Spark et Superset
dags/          DAGs Airflow (telecombda_pipelines.py)
docker/        Dockerfiles (image Spark maison)
docs/          bilans de sprint, benchmarks, architecture, mesures, figures
jobs/          jobs Spark : ingestion, batch, streaming, churn, dashboards
notebooks/     entraînement du modèle de churn
queries/       requêtes HiveQL (Sprint 2)
scripts/       initialisation de HDFS et des topics Kafka, smoke test
simulator/     simulateur de CDR
superset/      construction et export des dashboards
tests/         tests pytest
data/          données locales (ignoré par Git)
```

## Arrêt et remise à zéro

```bash
docker compose stop        # conserve les données
docker compose down -v     # supprime tout, volumes compris
```

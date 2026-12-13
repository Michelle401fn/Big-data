# TelecomBDA — Plateforme Big Data Télécom (ENSAM Meknès — ILSI 5A)

Architecture Lambda : Kafka → HDFS/Hive → Spark (batch, streaming, MLlib) → Superset.

## Prérequis
- Windows 10/11 + WSL2, Docker Desktop 4.x (8 Go RAM alloués via `.wslconfig` : `memory=8GB`, `swap=4GB`)
- Python 3.10+ (simulateur)

## Démarrage
```powershell
docker compose build
docker compose up -d
.\scripts\init_hdfs.ps1        # arborescence HDFS + politiques de stockage
.\scripts\create_topics.ps1    # topics cdr-events, billing-events, network-alerts
docker exec spark-master spark-submit /opt/telecombda/scripts/smoke_test.py
```
Après un redémarrage de Docker Desktop : `docker compose restart hive-metastore hive-server` avant d'utiliser beeline
(HiveServer2 garde sinon une connexion HDFS cassée).

## Interfaces
| Service | URL |
|---|---|
| HDFS NameNode | http://localhost:9870 |
| YARN | http://localhost:8088 |
| Spark Master | http://localhost:8080 |
| Kafka UI | http://localhost:8090 |
| Jupyter (token `telecombda`) | http://localhost:8888 |
| Airflow (admin / admin) | http://localhost:8085 |
| HiveServer2 (JDBC) | jdbc:hive2://localhost:10000 |

## Choix techniques
- HDFS : 1 NameNode + 2 DataNodes, facteur de réplication 2 (BF2)
- Hive 2.3.2 (images bde2020) avec metastore PostgreSQL partagé avec Spark
- Spark 3.5.1 standalone (1 master + 2 workers), image maison Python 3.10 + connecteur Kafka
- Kafka 3.5 (Confluent 7.5.3) + Zookeeper, rétention 7 j (cdr-events) / 30 j (network-alerts)
- Airflow 2.9.3 : DAGs `cdr_ingestion_hourly`, `daily_batch` (02 h), `weekly_batch` (lundi 03 h)

## Arrêt
```powershell
docker compose stop        # conserve les données
docker compose down -v     # supprime tout (volumes compris)
```

## Tests (livrable L4)
Les tests tournent dans le conteneur `spark-master` avec une session Spark **locale et isolée** (métastore Derby et
dossiers temporaires) : ils ne touchent ni à HDFS ni aux vraies tables `telecom.*` (un garde-fou arrête la suite si la
session n'est pas isolée).
```bash
docker exec spark-master pip install pytest pytest-cov      # une seule fois (déjà dans requirements.txt pour le prochain build)
docker exec -w /opt/telecombda spark-master python -m pytest --cov --cov-report=term-missing
```
Couverture mesurée sur `jobs/` et `simulator/` (`benchmark_optimisations.py` exclu : outil de mesure, pas du pipeline).
Fin du Sprint 3 : **107 tests, 0 échec, couverture 91 %**.

## Requêtes HiveQL (Sprint 2)
`queries/sprint2.hql` : 14 requêtes d'analyse (volume par heure/zone, KPIs, top clients, cellules en anomalie, risque de churn).
```bash
./queries/run_sprint2.sh                                              # dates par défaut
JOUR=2026-11-20 SEMAINE=2026-11-16 DATE_SCORE=2026-11-22 ./queries/run_sprint2.sh
```

## Table `client_profile` (préparation Sprint 3)
```bash
docker exec spark-master spark-submit /opt/telecombda/jobs/job_client_profile.py             # CSV Kaggle si présent, sinon synthétique
docker exec spark-master spark-submit /opt/telecombda/jobs/job_client_profile.py --synthetic
```
Pour utiliser le vrai dataset : placer `WA_Fn-UseC_-Telco-Customer-Churn.csv` dans `./data/` (dossier ignoré par Git).

## Streaming temps réel (Sprint 3)
Détection de 4 anomalies réseau (surcharge, taux d'échec, pic DATA, appel trop long), alertes en moins de 5 s
vers Kafka `network-alerts`, archivées dans la table Hive `telecom.realtime_alerts`.
```powershell
# Terminal 1 : détection (mode local + points de reprise sur disque local = faible latence)
docker exec -it spark-master spark-submit --master "local[3]" --driver-memory 2g /opt/telecombda/jobs/job_stream_alerts.py --checkpoint-dir file:///tmp/stream_alerts
# Terminal 2 : simulateur avec pannes
docker exec -it spark-master python /opt/telecombda/simulator/cdr_simulator.py --anomalies --anomaly-every 30 --anomaly-duration 90 --duration 300
```
Latence mesurée : ~3 à 5 s en mode local, contre 5 à 55 s en mode cluster (points de reprise HDFS trop lents sous Docker/Windows).

## Prédiction du churn (Sprint 3)
- **Entraînement** : `notebooks/03_churn_training.ipynb` (4 modèles MLlib : régression logistique, arbre de décision,
  Random Forest, GBT ; validation croisée 5 folds stratifiée). Fonctions réutilisables dans `jobs/churn_training.py`.
  Exécution complète (20 à 40 min) ou rapide (ajouter `-e CHURN_QUICK=1`, environ 10 min) :
  ```powershell
  docker exec -e CHURN_MASTER="local[3]" -w /opt/telecombda/notebooks jupyter jupyter nbconvert --to notebook --execute --inplace --ExecutePreprocessor.timeout=3600 03_churn_training.ipynb
  ```
- **Modèle** : `/data/models/churn_model_v1` (+ `churn_model_v1_meta` : seuil, colonnes d'entrée, métriques).
  Historique des métriques : table `telecom.churn_model_metrics`.
- **Scoring** : `job_churn_scoring.py` joint le profil client et applique le modèle (DAG `weekly_batch`, lundi 03 h).
  Niveaux de risque : ÉLEVÉ si p ≥ 0,70, MOYEN si p ≥ seuil du modèle (0,36), sinon FAIBLE.
  ```powershell
  docker exec spark-master spark-submit /opt/telecombda/jobs/job_churn_scoring.py --date 2026-12-11
  ```
- **Résultats** : AUC 0,834, rappel 70,3 %, précision 80,4 % sur le segment ÉLEVÉ. Détail et mesures : [docs/bilan_sprint3.md](docs/bilan_sprint3.md).

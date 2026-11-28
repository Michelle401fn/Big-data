# TelecomBDA — Plateforme Big Data Télécom (ENSAM Meknès — ILSI 5A)

Architecture Lambda : Kafka → HDFS/Hive → Spark (batch, streaming, MLlib) → Superset.

## Prérequis
- Windows 10/11 + WSL2, Docker Desktop 4.x (10 Go RAM alloués via `.wslconfig`)
- Python 3.10+ (simulateur)

## Démarrage
```powershell
docker compose build
docker compose up -d
.\scripts\init_hdfs.ps1        # arborescence HDFS + politiques de stockage
.\scripts\create_topics.ps1    # topics cdr-events, billing-events, network-alerts
docker exec spark-master spark-submit /opt/telecombda/scripts/smoke_test.py
```

## Interfaces
| Service | URL |
|---|---|
| HDFS NameNode | http://localhost:9870 |
| YARN | http://localhost:8088 |
| Spark Master | http://localhost:8080 |
| Kafka UI | http://localhost:8090 |
| Jupyter (token `telecombda`) | http://localhost:8888 |
| HiveServer2 (JDBC) | jdbc:hive2://localhost:10000 |

## Choix techniques
- HDFS : 1 NameNode + 2 DataNodes, facteur de réplication 2 (BF2)
- Hive 2.3.2 (images bde2020) avec metastore PostgreSQL partagé avec Spark
- Spark 3.5.1 standalone (1 master + 2 workers), image maison Python 3.10 + connecteur Kafka
- Kafka 3.5 (Confluent 7.5.3) + Zookeeper, rétention 7 j (cdr-events) / 30 j (network-alerts)

## Arrêt
```powershell
docker compose stop        # conserve les données
docker compose down -v     # supprime tout (volumes compris)
```

## Tests (Sprint 2, livrable L4)
Les tests tournent dans le conteneur `spark-master` avec une session Spark **locale et isolée** (métastore Derby et
dossiers temporaires) : ils ne touchent ni à HDFS ni aux vraies tables `telecom.*` (un garde-fou arrête la suite si la
session n'est pas isolée).
```bash
docker exec spark-master pip install pytest pytest-cov      # une seule fois (déjà dans requirements.txt pour le prochain build)
docker exec -w /opt/telecombda spark-master python -m pytest --cov --cov-report=term-missing
```
Couverture mesurée sur `jobs/` et `simulator/` (`benchmark_optimisations.py` exclu : outil de mesure, pas du pipeline).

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

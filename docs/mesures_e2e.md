# Mesures de l'intégration de bout en bout (Sprint 4)

Essai du 23/12/2026. Poste Linux, 14 Go de RAM, Docker 29.1.3. Cluster de 13 conteneurs, HDFS avec réplication 2, Kafka avec 3 topics, Spark avec 2 workers.

## Chaîne batch (1 000 000 de CDR)

| Étape | Résultat | Durée |
|---|---|---|
| Backfill du simulateur vers Kafka | 1 000 000 CDR, 10 094 invalides injectés, 0 erreur d'envoi | 314,9 s |
| Ingestion Kafka vers HDFS | 989 906 valides, 10 094 rejetés (1,01 %), 0 doublon | 117 s |
| `setup_cdr_raw` | 989 906 lignes, 30 partitions | 83,6 s |
| Profil clients (CSV Kaggle) | 7 043 clients, churn 26,5 % | 25,9 s |
| `daily_kpi` | 30 jours | 34,0 s |
| `cell_analysis` | 15 000 lignes, 34 ANOMALIE | 39,0 s |
| `top_clients` | 1 200 lignes, 6 semaines | 30,4 s |

## Machine learning (churn)

| Étape | Résultat | Durée |
|---|---|---|
| Entraînement (mode rapide, `CHURN_QUICK=1`) | Régression logistique retenue : AUC test 0,831 (CV 0,844), précision 0,537, rappel 0,711, seuil 0,32. Autres modèles : GBT 0,834, Random Forest 0,830, arbre de décision 0,571 | 3 min 30 s |
| Scoring (`--date 2026-12-14`) | 7 043 clients scorés | 37,9 s |

## Streaming (15 min, 150 000 CDR, environ 10 000/min)

| Règle | Alertes | Latence moyenne |
|---|---|---|
| HIGH_FAILURE_RATE | 22 | 2,0 s |
| CELL_OVERLOAD | 9 | 2,4 s |
| CALL_TIMEOUT | 4 | 2,3 s |
| DATA_PEAK | 0 | non déclenchée (le simulateur n'injecte que des cellules surchargées ; règle couverte par `tests/test_stream_alerts.py::test_pic_data_par_zone`) |

Total : 35 alertes, latence maximale 4,3 s (cible < 5 s). Cohérence : la somme des offsets du topic `network-alerts` est 35 et `telecom.realtime_alerts` contient 35 lignes.

## Tableaux de bord

| Étape | Résultat | Durée |
|---|---|---|
| `job_dashboard_marts` | tables de synthèse | 31,5 s |
| `setup_dashboard_views` | 10 vues `telecom.v_*` | environ 30 s |
| `build_dashboards.py` | 10 datasets, 4 dashboards, 39 graphiques (Réseau 10, Commercial 10, Alertes 9, Churn 10) | |

Lignes par vue : v_kpi_jour 300, v_volume_horaire 21 414, v_cellules 15 000, v_top_clients 1 200, v_clients 7 043, v_revenus_zone 30, v_alertes 35, v_incidents 12, v_churn_scores 7 043, v_model_metrics 4.

## Orchestration Airflow

| DAG | Exécution | Durée |
|---|---|---|
| `weekly_batch` (déclenchement manuel) | succès | 2 min 32 s |
| `weekly_batch` (rattrapage planifié 2026-12-14) | succès | 1 min 06 s |
| `daily_batch` (22/12) | succès | 1 min 20 s |

## Limites et remarques

- Airflow utilise SQLite et SequentialExecutor : adapté au projet, à remplacer par PostgreSQL et LocalExecutor ou CeleryExecutor en production.
- Le déclenchement manuel de `weekly_batch` score à la date ds + 6 jours (dates futures).
- Après un redémarrage du NameNode, attendre la fin du mode sans échec HDFS avant de lancer un job.
- Le topic `billing-events` est créé mais non exploité.
- Le guide de passation annonce 17 conteneurs ; les fichiers Compose en définissent 18 (13 actifs en fonctionnement normal).

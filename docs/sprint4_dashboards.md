# Sprint 4 — Dashboards Superset (livrable L7)

## Architecture de la visualisation

```
tables Hive telecom.*  ──►  vues Spark SQL telecom.v_*  ──►  Spark Thrift Server (port 10001)  ──►  Apache Superset (port 8089)
(pipeline batch,           (setup_dashboard_views.py :        (SQL sur le même métastore Hive)       4 dashboards, 39 graphiques
 streaming, ML)             vraies dates, villes, dernier                                            (superset/build_dashboards.py)
                            scoring, dernier entraînement)
```

**Pourquoi Spark Thrift Server et pas HiveServer2 ?** Avec Hive 2.3, chaque requête d'agrégation devient un job MapReduce
sur YARN (20 à 40 s par graphique). Spark SQL lit les mêmes tables, via le même métastore, en quelques secondes.
Superset s'y connecte avec le pilote PyHive (protocole HiveServer2) : `hive://superset@spark-thrift:10001/telecom`.

**Pourquoi des vues ?** Les tables stockent leurs dates en texte (partitions `kpi_date='2026-12-11'`). Les vues ajoutent
de vraies colonnes DATE pour les axes temporels, joignent les villes, et ne gardent que le dernier scoring de churn et le
dernier entraînement du modèle. Ce sont des vues : elles suivent les nouvelles données sans être recalculées.

**Tables ajoutées pour les dashboards** (`jobs/job_dashboard_marts.py`) :
- `client_home_zone` / `revenue_by_zone` : zone principale de chaque client (celle où il appelle le plus) → revenus par zone ;
- `network_incidents` : alertes temps réel regroupées en incidents (alertes d'une même cellule à moins de 2 min d'écart
  = un incident) → historique et **MTTR** (durée moyenne entre début et fin d'un incident).

## Les 4 dashboards

| Dashboard | Graphiques | Exigences du cahier des charges (§4.6) |
|---|---|---|
| **Réseau** | appels, taux d'échec, taux de coupure, cellules en anomalie ; évolution quotidienne des appels et des échecs par ville ; taux de coupure par zone ; carte de chaleur des 500 cellules (indice de charge) ; cellules les plus souvent en anomalie ; volume horaire par type d'appel | carte de chaleur des cellules, taux de coupure par zone, évolution temporelle |
| **Commercial** | clients, revenu mensuel, revenu perdu (churn), taux de churn ; revenu par zone et contrat ; répartition par abonnement et par service internet ; churn par ancienneté ; revenu perdu par zone ; top 10 clients de la dernière semaine (voix, data, SMS) | top clients, répartition par type d'abonnement, revenus par zone |
| **Alertes** | alertes, incidents, MTTR, latence de détection ; alertes par minute et par type ; MTTR par type ; dernières alertes ; latence par type ; historique des incidents | alertes temps réel, historique incidents, MTTR |
| **Churn (ML)** | clients à risque ÉLEVÉ, revenu à risque, AUC, rappel ; distribution des scores ; clients par niveau de risque ; churn réel par niveau ; revenu à risque par zone ; performance des 4 modèles ; liste des clients à risque élevé | distribution des scores churn, liste clients à risque, performance du modèle |

Couleurs fixes partout : ÉLEVÉ / CRITIQUE en rouge, MOYEN / ALERTE en orange, FAIBLE en vert.

## Reconstruire les dashboards

```powershell
docker compose up -d spark-thrift superset
docker exec spark-master spark-submit /opt/telecombda/jobs/job_dashboard_marts.py       # revenus par zone, incidents
docker exec spark-master spark-submit /opt/telecombda/jobs/setup_dashboard_views.py     # vues (une fois suffit)
docker exec superset python /opt/telecombda/superset/build_dashboards.py               # crée / recrée les 4 dashboards
```
Superset : http://localhost:8089 (admin / admin). Le script est rejouable (il recrée ses dashboards) : après une retouche
manuelle dans l'interface, exporter au lieu de relancer le script.

Export (livrable L7) : `superset/telecombda_dashboards.zip` (importable dans un autre Superset : *Tableaux de bord → Importer*).
Captures d'écran : `superset/captures/`.

## Tests

`tests/test_dashboard_marts.py` (zone principale, revenus, regroupement des alertes en incidents, MTTR) et
`tests/test_dashboard_views.py` (chaque vue est compilée sur les vrais schémas des tables du pipeline).
Total du projet : 117 tests, couverture 92 %.

## Reste à faire pour finir le Sprint 4 (binôme)

1. **Intégration de bout en bout** : un scénario complet rejoué depuis zéro (simulateur → Kafka → ingestion → batch →
   streaming → scoring → dashboards), chronométré, à décrire dans le rapport ; vérifier les 3 DAGs Airflow actifs.
2. **Rapport final (L8, 50 pages min.)** : contexte, architecture, résultats, conclusion. Matière déjà prête :
   `README.md`, `docs/benchmarks_sprint2.md`, `docs/bilan_sprint3.md`, ce document, le notebook et les captures.
3. **Soutenance (L9)** : 20 min de présentation + 10 min de démonstration live (prévoir le démarrage du cluster par
   groupes, voir README, et une démo du streaming avec le simulateur en mode anomalies).

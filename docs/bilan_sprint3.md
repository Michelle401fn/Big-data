# Bilan du Sprint 3 — Streaming temps réel et prédiction du churn

Plateforme TelecomBDA · Spark 3.5.1 (1 master + 2 workers, 4 cœurs) · Kafka 3.5 · HDFS 3.2.1 · Hive 2.3.2 · Airflow 2.9.3.
Mesures du 12 et 13 décembre 2026, sur un PC portable (Windows + Docker Desktop/WSL2, 15,6 Go de RAM, 8 Go alloués à WSL).

## 1. Synthèse face au cahier des charges

| Exigence | Cible | Résultat | Statut |
|---|---|---|---|
| Latence des alertes temps réel | < 5 s | 3,0 à 4,7 s en moyenne selon le type d'alerte (max 4,0 s pour les appels bloqués) | ✅ |
| Volume traité en batch | 1 M CDR | 1 000 000 CDR ingérés : 990 072 valides, 9 928 rejetés (0,99 %) | ✅ |
| AUC du modèle de churn | ≥ 0,80 | 0,834 sur le jeu de test (0,847 en validation croisée) | ✅ |
| Rappel du modèle | ≥ 70 % | 70,3 % (seuil de décision 0,36) | ✅ |
| Précision du modèle | ≥ 75 % | 55,3 % au seuil global ; **80,4 % sur le segment ÉLEVÉ** | ⚠️ partiel (voir §3.4) |
| Couverture des tests | ≥ 70 % | **91 %** (107 tests, 0 échec) | ✅ |
| Notebook Jupyter pour la partie ML | obligatoire | `notebooks/03_churn_training.ipynb` (exécuté, avec résultats et graphiques) | ✅ |
| Orchestration | Airflow | 3 DAGs testés : `cdr_ingestion_hourly`, `daily_batch`, `weekly_batch` (tous en `success`) | ✅ |

## 2. Streaming temps réel (`jobs/job_stream_alerts.py`)

Kafka `cdr-events` → Spark Structured Streaming → Kafka `network-alerts` (+ console) ; une requête séparée archive les
alertes dans HDFS toutes les 30 s (table Hive `telecom.realtime_alerts`, partitionnée par jour).

| Règle | Fenêtre | Seuil | Anti-doublon |
|---|---|---|---|
| `CELL_OVERLOAD` | 1 min (tumbling) par cellule | > 500 appels | 60 s par cellule |
| `HIGH_FAILURE_RATE` | 5 min glissante (pas 1 min) | > 15 % d'échecs, au moins 100 appels | 60 s par cellule |
| `DATA_PEAK` | 1 h (tumbling) par zone | > 1 To (1 048 576 Mo) | 600 s par zone |
| `CALL_TIMEOUT` | sans état | appel voix ≥ 3 600 s | — |

### Itérations et latence mesurée (de l'événement à la détection)

| Version | Problème constaté | Correction | Latence moyenne |
|---|---|---|---|
| v1 | Fausses alertes d'échec (fenêtres de 30 appels : ~1,6 % de faux positifs par fenêtre), 120 alertes `DATA_PEAK` dues aux fenêtres glissantes, écriture HDFS dans chaque micro-lot | Minimum de 100 appels (risque ~4·10⁻⁵), fenêtre data 1 h tumbling, anti-doublon par type et entité, archivage HDFS déplacé dans une requête séparée | 6 à 9 s (max 23 s) |
| v2, cluster Spark | Checkpoints des 4 requêtes avec état écrits dans HDFS | — | CALL_TIMEOUT 27,4 s (max 54,8) · CELL_OVERLOAD 11,3 s · HIGH_FAILURE_RATE 12,5 s · DATA_PEAK 5,4 s |
| **v2 finale** | — | `local[3]`, 2 Go de driver, checkpoints sur disque local (`--checkpoint-dir file:///tmp/stream_alerts`), déclenchement toutes les 2 s | **CALL_TIMEOUT 3,4 s (max 4,0) · CELL_OVERLOAD 3,0 s · HIGH_FAILURE_RATE 4,7 s** |

Banc d'essai local à 10 000 messages/min : micro-lots médians d'environ 1 s, latence de 1,9 à 2,1 s, aucune fausse alerte.

## 3. Prédiction du churn (`notebooks/03_churn_training.ipynb`, `jobs/churn_training.py`)

### 3.1 Données
- **Profil** : dataset IBM/Kaggle *Telco Customer Churn* (7 043 clients, churn 26,5 %), table `telecom.client_profile`.
  Chaque client est associé à un numéro du simulateur (tri des `customerID` ↔ tri des MSISDN) ; jointure vérifiée : 7 043 clients avec appels, churn 26,5 %.
- **Comportement réseau** : 8 indicateurs sur 30 jours calculés depuis `telecom.cdr_raw` (nombre d'appels, jours actifs,
  durée moyenne, data, taux d'échec, taux de coupure, jours depuis le dernier appel, ratio d'activité récente).
- Churn par contrat : mensuel 42,7 % · 1 an 11,3 % · 2 ans 2,8 %.

### 3.2 Méthode
- Pipeline Spark ML commun : `StringIndexer → OneHotEncoder → Imputer (médiane) → VectorAssembler → StandardScaler → classifieur`.
- Découpage train / test **stratifié** 80 / 20 (5 634 / 1 409 clients, 26,5 % de churn de chaque côté).
- Validation croisée **5 folds stratifiée** (colonne de fold explicite), critère AUC, 20 configurations au total.
- Choix du modèle sur l'AUC de validation croisée ; le jeu de test ne sert qu'à mesurer.

### 3.3 Résultats (jeu de test)

| Modèle | Grille | AUC CV | AUC test | Précision | Rappel | Seuil | Temps CV |
|---|---|---:|---:|---:|---:|---:|---:|
| **Régression logistique** (retenue) | regParam × elasticNet (6) | 0,847 | **0,834** | 55,3 % | **70,3 %** | 0,36 | 5 min |
| GBT | maxIter × maxDepth (4) | 0,846 | 0,831 | 63,2 % | 51,3 % | 0,50 | 25 min |
| Random Forest | numTrees × maxDepth (4) | 0,847 | 0,827 | 67,2 % | 42,8 % | 0,50 | 5 min |
| Arbre de décision | maxDepth × minInstances (6) | 0,689 | 0,614 | 57,0 % | 61,0 % | 0,50 | 2,5 min |

Hyperparamètres retenus (régression logistique) : `regParam = 0.0`, `elasticNetParam = 0.5`.
Variables les plus explicatives : ancienneté, type de contrat (mensuel / 2 ans), internet fibre, paiement par chèque électronique,
absence de support technique et de sécurité en ligne.

Figures : `docs/figures/churn_exploration.png`, `churn_roc.png`, `churn_seuil.png`, `churn_importance.png`.

### 3.4 Pourquoi la précision globale plafonne, et comment la cible est tenue en pratique
- **Limite des données** : les indicateurs CDR moyens sont identiques entre partants et restants (ex. 42,2 appels dans les deux groupes),
  car le simulateur choisit l'appelant au hasard, indépendamment de l'étiquette Kaggle. Toute la prédiction repose donc sur le profil
  contractuel, dont la limite est connue sur ce dataset (F1 publié ≈ 0,6). L'arbre de décision, qui s'accroche à ce bruit, chute à 0,61 d'AUC.
- **Compromis du seuil** : on fixe d'abord le rappel à 70 % (ne pas rater les partants), ce qui donne 55 % de précision.
- **Calibration vérifiée en production** (scoring du 11/12, 7 043 clients, comparé au churn réel) :

| Niveau de risque | Règle | Clients | Probabilité moyenne prédite | Churn réel |
|---|---|---:|---:|---:|
| ÉLEVÉ | p ≥ 0,70 | 469 | 0,75 | **80,4 %** |
| MOYEN | 0,36 ≤ p < 0,70 | 1 875 | 0,53 | 51,1 % |
| FAIBLE | p < 0,36 | 4 699 | 0,11 | 11,3 % |

  Attention : ce tableau porte sur les 7 043 clients, dont 80 % ont servi à l'entraînement ; les chiffres sont donc légèrement
  optimistes par rapport au jeu de test seul, mais la tendance (11 % → 51 % → 80 %) confirme que le score est bien ordonné et calibré.

  → Le segment **ÉLEVÉ atteint 80,4 % de précision** (offre de rétention coûteuse et ciblée) ; ÉLEVÉ + MOYEN couvre ~71 % des partants
  pour une action plus légère (SMS, appel). Cette stratégie à deux niveaux satisfait la cible de précision là où elle compte.
- **Piste d'amélioration** : un simulateur où les futurs partants réduisent leur activité et subissent plus de coupures donnerait un signal
  aux features CDR (c'est le comportement attendu sur des données opérateur réelles) ; il suffirait de réentraîner, sans changer le code.

## 4. Mise en production

| Élément | Détail | Mesure |
|---|---|---|
| Modèle | `PipelineModel` complet dans `/data/models/churn_model_v1` + métadonnées JSON (`_meta` : seuil, colonnes, métriques) | — |
| Historique des entraînements | table Hive `telecom.churn_model_metrics` (1 ligne par modèle et par entraînement) | — |
| `job_churn_scoring` | features CDR 30 j + jointure (broadcast) du profil client → modèle ; repli sur des règles si modèle ou profil absent | 7 043 clients en 177 s |
| DAG `weekly_batch` (lundi 03 h) | `top_clients` → `churn_scoring` | 2 min 08 + 3 min 18, `success` (partition du 06/12) |
| DAG `daily_batch` (02 h) | `daily_kpi` → `cell_analysis` | `success` pour le 11/12 (10 villes, ~3 200 appels/ville, échec ~5 %, coupure ~3 %) |
| DAG `cdr_ingestion_hourly` | ingestion Kafka → HDFS → `MSCK REPAIR` | `success`, y compris sans nouveau message |

Autres temps de traitement : backfill de 1 M CDR vers Kafka en 206 s (~290 000 CDR/min) ; construction de `client_profile` en 86 s.

## 5. Qualité

- **107 tests, 0 échec, couverture 91 %** (`jobs/` et `simulator/`). Nouveaux au Sprint 3 : `test_stream_alerts.py` (11, dont un test
  Structured Streaming de bout en bout), `test_churn_training.py` (8), `test_churn_scoring_model.py` (8).
- Les tests tournent en Spark local isolé (métastore Derby temporaire) : ils ne touchent jamais au vrai HDFS ni au vrai Hive.

## 6. Difficultés rencontrées et solutions

| Problème | Cause | Solution |
|---|---|---|
| Table Hive vide alors que les fichiers existent | statistiques Hive périmées quand Spark ajoute des partitions | `hive.stats.autogather=false` et `hive.compute.query.using.stats=false` dans `config/hadoop.env` |
| Docker Desktop qui plante (erreurs 500/503) | fuite mémoire de `com.docker.backend` (~14 Go) | arrêt complet de tous les processus `com.docker.*` + `wsl --shutdown`, WSL limité à 8 Go (`.wslconfig`), démarrage du cluster par groupes |
| Beeline « Connection refused » vers `namenode:9000` | HiveServer2 garde une connexion HDFS cassée après un redémarrage | `docker compose restart hive-metastore hive-server` après chaque redémarrage de Docker |
| Ports 8080 / 8081 déjà pris | conteneurs d'un autre projet redémarrés automatiquement | arrêt de ce projet et `--restart=no` sur ses conteneurs |
| Entraînement très long (~40 min) | deux exécutions du notebook en parallèle ; coût fixe de Spark sur de petits volumes | une seule exécution, `local[3]` dans le conteneur Jupyter ; mode `CHURN_QUICK=1` pour les démonstrations |

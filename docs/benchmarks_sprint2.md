# Mesures d'optimisation, Sprint 2

Généré le 2026-11-22 20:35 UTC. 1930090 CDR dans `cdr_raw`, 31 jours, 3 essai(s) par variante, calcul seul (Spark déjà démarré, résultat jeté).
Cluster : 4 coeurs au total, Spark 3.5.1.

| Expérience | Variante | Médiane (s) | Min (s) | Rapport vs 1re variante (x<1 = plus rapide) | Remarque |
|---|---|---:|---:|---:|---|
| shuffle | AQE activé, 8 partitions (config actuelle) | 17.85 | 16.99 | x1.00 |  |
| shuffle | AQE désactivé, 200 partitions (défaut de Spark) | 26.75 | 25.15 | x1.50 |  |
| shuffle | AQE désactivé, 8 partitions | 14.27 | 13.73 | x0.80 |  |
| shuffle | AQE désactivé, 4 partitions | 14.19 | 13.82 | x0.79 |  |
| shuffle | AQE activé, 200 partitions | 14.19 | 13.82 | x0.79 |  |
| cache | avec .cache() (version actuelle du job) | 13.87 | 13.72 | x1.00 |  |
| cache | sans cache (les fichiers sont relus 3 fois) | 5.54 | 5.13 | x0.40 |  |
| jointure | broadcast (version actuelle du job) | 8.26 | 8.09 | x1.00 | plan : BroadcastHashJoin |
| jointure | jointure classique (sort-merge) | 7.91 | 7.87 | x0.96 | plan : SortMergeJoin |
| partitions | filtre sur year/month/day (version actuelle) | 0.55 | 0.49 | x1.00 | dossiers non demandés ignorés |
| partitions | filtre sur call_start (tout est lu) | 1.24 | 1.10 | x2.24 | tous les fichiers lus |
| fichiers | fichiers actuels (280 fichiers) | 0.79 | 0.78 | x1.00 |  |
| fichiers | après regroupement (31 fichiers) | 0.41 | 0.37 | x0.53 |  |

Fichiers Parquet avant regroupement : 280 (108 Mo, 394 Ko en moyenne, jusqu'à 24 par jour).

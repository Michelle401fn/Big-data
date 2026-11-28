"""
benchmark_optimisations : mesure l'effet des optimisations Spark sur NOS jobs, avec NOS données.

Le script ne modifie aucune table : chaque variante calcule le même résultat qu'un vrai job, mais le jette
("noop") pour ne mesurer que le temps de calcul (sans le démarrage de Spark, ni l'écriture).
Chaque variante est lancée plusieurs fois ; on garde la médiane (robuste aux à-coups de la machine).

Cinq expériences :
  1. shuffle : nombre de partitions après un regroupement, et AQE (réglage automatique de Spark)
  2. cache   : garder en mémoire un DataFrame réutilisé 3 fois (job_cell_analysis)
  3. jointure: broadcast (petite table envoyée à tous les workers) ou jointure classique (job_daily_kpi)
  4. partitions Hive : lire UN jour grâce au dossier year/month/day, ou tout lire puis filtrer
  5. petits fichiers : état des fichiers Parquet dans HDFS, puis lecture après regroupement (compaction)

Résultat : tableau affiché + fichier Markdown pour le rapport (docs/benchmarks_sprint2.md).

Lancement (compter 5 à 10 minutes ; --runs 1 pour une version rapide) :
  docker exec spark-master spark-submit /opt/telecombda/jobs/benchmark_optimisations.py
  docker exec spark-master spark-submit /opt/telecombda/jobs/benchmark_optimisations.py --runs 1
"""
import argparse
import os
import statistics
import time
from datetime import datetime, timezone

from pyspark.sql import DataFrame, SparkSession, functions as F

import job_cell_analysis
import job_daily_kpi

BASE = os.getenv("TELECOMBDA_BASE", "hdfs://namenode:9000/data")
RAW_PATH = f"{BASE}/raw/cdr"
TMP_PATH = f"{BASE}/tmp/cdr_raw_compacted"
OUT_MD = os.getenv("BENCH_OUT", "/opt/telecombda/docs/benchmarks_sprint2.md")

AQE = "spark.sql.adaptive.enabled"
SHUFFLE = "spark.sql.shuffle.partitions"
BROADCAST_THRESHOLD = "spark.sql.autoBroadcastJoinThreshold"


def parse_args():
    p = argparse.ArgumentParser(description="Benchmark des optimisations Spark")
    p.add_argument("--runs", type=int, default=3, help="répétitions par variante (défaut 3)")
    return p.parse_args()


def measure(spark, build, runs):
    """build() retourne un DataFrame neuf. Retourne la liste des durées (s) du calcul seul."""
    times = []
    for _ in range(runs):
        spark.catalog.clearCache()                # repart d'une mémoire vide à chaque essai
        df = build()
        t0 = time.perf_counter()
        df.write.format("noop").mode("overwrite").save()
        times.append(time.perf_counter() - t0)
    return times


def warm_up(spark, build):
    """Un essai non compté : le premier calcul d'une expérience paie la compilation du code (JIT) et fausserait la 1re variante."""
    spark.catalog.clearCache()
    build().write.format("noop").mode("overwrite").save()


def plan_of(df):
    return df._jdf.queryExecution().executedPlan().toString()


def file_stats(spark, path):
    """Nombre, taille et taille moyenne des fichiers Parquet sous path (par l'API Hadoop, sans rien lire)."""
    p = spark._jvm.org.apache.hadoop.fs.Path(path)
    fs = p.getFileSystem(spark._jsc.hadoopConfiguration())
    it = fs.listFiles(p, True)
    n, total, per_dir = 0, 0, {}
    while it.hasNext():
        st = it.next()
        if st.getPath().getName().endswith(".parquet"):
            n += 1
            total += st.getLen()
            d = st.getPath().getParent().toString()
            per_dir[d] = per_dir.get(d, 0) + 1
    return {"fichiers": n, "mo": total / 1048576.0,
            "ko_moyen": (total / 1024.0 / n) if n else 0.0,
            "max_par_jour": max(per_dir.values()) if per_dir else 0}


def main():
    args = parse_args()
    spark = (SparkSession.builder.appName("benchmark_optimisations").enableHiveSupport().getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    initial = {k: spark.conf.get(k) for k in (AQE, SHUFFLE, BROADCAST_THRESHOLD)}

    cdr = spark.table("telecom.cdr_raw")
    n_rows = cdr.count()                          # échauffement : fichiers déjà lus une fois
    parts = [r[0] for r in spark.sql("SHOW PARTITIONS telecom.cdr_raw").collect()]
    days = sorted("-".join(p.split("/")[i].split("=")[1] for i in range(3)) for p in parts)
    typical_day = days[len(days) // 2]            # un jour "normal" (pas le jour gonflé du test d'anomalies)
    print(f">> {n_rows} lignes dans cdr_raw, {len(days)} jours, jour typique pour le test 4 : {typical_day}")

    results = []   # (expérience, variante, durées, remarque)

    def record(group, label, times, note=""):
        results.append((group, label, times, note))
        print(f"   {group:<11} | {label:<46} | médiane {statistics.median(times):6.2f} s")

    # ---------------------------------------------------------------- 1) shuffle et AQE
    print("\n== 1) Nombre de partitions de shuffle et AQE (job_cell_analysis, tous les jours)")
    warm_up(spark, lambda: job_cell_analysis.compute_cell_performance(cdr))
    for label, aqe, n in [("AQE activé, 8 partitions (config actuelle)", "true", "8"),
                          ("AQE désactivé, 200 partitions (défaut de Spark)", "false", "200"),
                          ("AQE désactivé, 8 partitions", "false", "8"),
                          ("AQE désactivé, 4 partitions", "false", "4"),
                          ("AQE activé, 200 partitions", "true", "200")]:
        spark.conf.set(AQE, aqe)
        spark.conf.set(SHUFFLE, n)
        record("shuffle", label, measure(spark, lambda: job_cell_analysis.compute_cell_performance(cdr), args.runs))
    spark.conf.set(AQE, initial[AQE])
    spark.conf.set(SHUFFLE, initial[SHUFFLE])

    # ---------------------------------------------------------------- 2) cache
    print("\n== 2) Cache d'un DataFrame réutilisé (job_cell_analysis)")
    record("cache", "avec .cache() (version actuelle du job)",
           measure(spark, lambda: job_cell_analysis.compute_cell_performance(cdr), args.runs))
    original_cache = DataFrame.cache
    DataFrame.cache = lambda self: self           # neutralise .cache() le temps de la mesure
    try:
        record("cache", "sans cache (les fichiers sont relus 3 fois)",
               measure(spark, lambda: job_cell_analysis.compute_cell_performance(cdr), args.runs))
    finally:
        DataFrame.cache = original_cache

    # ---------------------------------------------------------------- 3) broadcast
    print("\n== 3) Jointure broadcast ou classique (job_daily_kpi, table des zones)")
    zones = spark.createDataFrame(job_daily_kpi.ZONES, ["zone", "ville"])
    spark.conf.set(AQE, "false")                  # pour lire le vrai type de jointure dans le plan
    warm_up(spark, lambda: job_daily_kpi.compute_kpis(cdr, zones)[0])
    daily_b, _ = job_daily_kpi.compute_kpis(cdr, zones)
    join_b = "BroadcastHashJoin" if "BroadcastHashJoin" in plan_of(daily_b) else "autre"
    record("jointure", "broadcast (version actuelle du job)",
           measure(spark, lambda: job_daily_kpi.compute_kpis(cdr, zones)[0], args.runs), f"plan : {join_b}")
    original_broadcast = F.broadcast
    F.broadcast = lambda df: df                   # retire l'indication broadcast du code
    spark.conf.set(BROADCAST_THRESHOLD, "-1")     # et interdit à Spark de la deviner
    try:
        daily_s, _ = job_daily_kpi.compute_kpis(cdr, zones)
        join_s = "SortMergeJoin" if "SortMergeJoin" in plan_of(daily_s) else "autre"
        record("jointure", "jointure classique (sort-merge)",
               measure(spark, lambda: job_daily_kpi.compute_kpis(cdr, zones)[0], args.runs), f"plan : {join_s}")
    finally:
        F.broadcast = original_broadcast
        spark.conf.set(BROADCAST_THRESHOLD, initial[BROADCAST_THRESHOLD])
        spark.conf.set(AQE, initial[AQE])

    # ---------------------------------------------------------------- 4) partitions Hive
    print(f"\n== 4) Lire un seul jour ({typical_day}) : dossier de partition ou filtre sur la colonne")
    spark.conf.set(AQE, "false")
    day_col = F.concat_ws("-", "year", "month", "day")
    by_partition = lambda: job_daily_kpi.compute_kpis(spark.table("telecom.cdr_raw")
                                                      .filter(day_col == typical_day), zones)[0]
    by_column = lambda: job_daily_kpi.compute_kpis(spark.table("telecom.cdr_raw")
                                                   .filter(F.to_date("call_start") == F.lit(typical_day).cast("date")),
                                                   zones)[0]
    warm_up(spark, by_partition)
    plan = plan_of(by_partition())
    pruned = "PartitionFilters:" in plan and "PartitionFilters: []" not in plan
    record("partitions", "filtre sur year/month/day (version actuelle)", measure(spark, by_partition, args.runs),
           "dossiers non demandés ignorés" if pruned else "")
    record("partitions", "filtre sur call_start (tout est lu)", measure(spark, by_column, args.runs),
           "tous les fichiers lus")
    spark.conf.set(AQE, initial[AQE])

    # ---------------------------------------------------------------- 5) petits fichiers
    print("\n== 5) Petits fichiers Parquet")
    before = file_stats(spark, RAW_PATH)
    print(f"   état actuel : {before['fichiers']} fichiers, {before['mo']:.0f} Mo, "
          f"{before['ko_moyen']:.0f} Ko en moyenne, jusqu'à {before['max_par_jour']} fichiers pour un même jour")
    heavy = lambda src: src.groupBy("year", "month", "day", "cell_id", "call_type").count()
    warm_up(spark, lambda: heavy(spark.read.parquet(RAW_PATH)))
    record("fichiers", f"fichiers actuels ({before['fichiers']} fichiers)",
           measure(spark, lambda: heavy(spark.read.parquet(RAW_PATH)), args.runs))
    try:
        (spark.read.parquet(RAW_PATH).repartition("year", "month", "day")
         .write.mode("overwrite").partitionBy("year", "month", "day").parquet(TMP_PATH))
        after = file_stats(spark, TMP_PATH)
        print(f"   après compaction : {after['fichiers']} fichiers, {after['mo']:.0f} Mo, "
              f"{after['ko_moyen']:.0f} Ko en moyenne")
        record("fichiers", f"après regroupement ({after['fichiers']} fichiers)",
               measure(spark, lambda: heavy(spark.read.parquet(TMP_PATH)), args.runs))
    finally:
        p = spark._jvm.org.apache.hadoop.fs.Path(TMP_PATH)
        p.getFileSystem(spark._jsc.hadoopConfiguration()).delete(p, True)   # on ne laisse pas de copie
        print("   copie temporaire supprimée")

    # ---------------------------------------------------------------- tableau final
    lines = [f"# Mesures d'optimisation, Sprint 2",
             "",
             f"Généré le {datetime.now(timezone.utc):%Y-%m-%d %H:%M} UTC. {n_rows} CDR dans `cdr_raw`, {len(days)} jours, "
             f"{args.runs} essai(s) par variante, calcul seul (Spark déjà démarré, résultat jeté).",
             f"Cluster : {spark.sparkContext.defaultParallelism} coeurs au total, Spark {spark.version}.",
             "",
             "| Expérience | Variante | Médiane (s) | Min (s) | Rapport vs 1re variante (x<1 = plus rapide) | Remarque |",
             "|---|---|---:|---:|---:|---|"]
    ref = {}
    for group, label, times, note in results:
        med = statistics.median(times)
        ref.setdefault(group, med)
        lines.append(f"| {group} | {label} | {med:.2f} | {min(times):.2f} | x{med / ref[group]:.2f} | {note} |")
    lines += ["", f"Fichiers Parquet avant regroupement : {before['fichiers']} ({before['mo']:.0f} Mo, "
                  f"{before['ko_moyen']:.0f} Ko en moyenne, jusqu'à {before['max_par_jour']} par jour)."]
    report = "\n".join(lines)
    print("\n" + report)
    os.makedirs(os.path.dirname(OUT_MD), exist_ok=True)
    with open(OUT_MD, "w", encoding="utf-8") as f:
        f.write(report + "\n")
    print(f"\n>> Rapport écrit dans {OUT_MD}")
    spark.stop()


if __name__ == "__main__":
    main()

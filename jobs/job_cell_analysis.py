"""
job_cell_analysis : performance de chaque cellule réseau, jour par jour (telecom.cell_performance).

Pour chaque cellule et chaque jour :
  - charge       : nb_appels, indice_charge (1.0 = cellule moyenne du jour), rang_charge (1 = la plus chargée)
  - qualité      : taux_echec_pct, taux_coupure_pct (mêmes définitions que job_daily_kpi)
  - pointes      : pic_appels_minute (max d'appels sur UNE minute), minutes_surcharge
                   (nb de minutes au-dessus de 500 appels), heure_pointe (heure la plus chargée)
  - statut       : ANOMALIE si au moins une minute en surcharge, ou taux d'échec > 15 %
                   (seuils du cahier des charges), sinon NORMAL

Rejouable : relancer un jour déjà calculé le remplace (pas de doublon).

Lancement (par défaut : la veille) :
  spark-submit job_cell_analysis.py
  spark-submit job_cell_analysis.py --date 2026-11-20
  spark-submit job_cell_analysis.py --start-date 2026-10-23 --end-date 2026-11-21
  spark-submit job_cell_analysis.py --all
  spark-submit job_cell_analysis.py --all --cache      # variante avec cache, pour comparer les durées
"""
import argparse
import os
import time
from datetime import datetime, timedelta, timezone

from pyspark.sql import SparkSession, Window, functions as F

BASE = os.getenv("TELECOMBDA_BASE", "hdfs://namenode:9000/data")
OUT = f"{BASE}/processed/cdr_aggregated"

SEUIL_SURCHARGE_APPELS_MIN = 500   # appels/minute sur une cellule (BF4)
SEUIL_ECHEC_PCT = 15.0             # taux d'échec anormal (BF4)
MIN_APPELS_POUR_STATUT = 30        # en dessous, trop peu d'appels pour juger un taux

DDL = f"""
CREATE EXTERNAL TABLE IF NOT EXISTS telecom.cell_performance (
  cell_id              STRING,
  zone                 STRING,
  nb_appels            BIGINT,
  nb_failed            BIGINT,
  nb_dropped           BIGINT,
  taux_echec_pct       DOUBLE,
  taux_coupure_pct     DOUBLE,
  duree_moy_voice_sec  DOUBLE,
  data_total_mb        DOUBLE,
  pic_appels_minute    BIGINT,
  minutes_surcharge    BIGINT,
  heure_pointe         INT,
  indice_charge        DOUBLE,
  rang_charge          INT,
  statut               STRING
)
PARTITIONED BY (kpi_date STRING)
STORED AS PARQUET
LOCATION '{OUT}/cell_performance'
"""


def parse_args():
    p = argparse.ArgumentParser(description="Performance par cellule réseau")
    p.add_argument("--date", help="un seul jour (AAAA-MM-JJ)")
    p.add_argument("--start-date", help="premier jour (AAAA-MM-JJ)")
    p.add_argument("--end-date", help="dernier jour (AAAA-MM-JJ)")
    p.add_argument("--all", action="store_true", help="tous les jours de cdr_raw")
    p.add_argument("--cache", action="store_true",
                   help="garde les CDR en mémoire pendant le calcul (plus lent ici : sert aux comparaisons)")
    a = p.parse_args()
    if a.date:
        a.start_date = a.end_date = a.date
    if not a.all and not a.start_date:
        yesterday = (datetime.now(timezone.utc) - timedelta(days=1)).strftime("%Y-%m-%d")
        a.start_date = a.end_date = yesterday
    if not a.all and not a.end_date:
        a.end_date = a.start_date
    return a


def compute_cell_performance(cdr, use_cache=False):
    """cdr : colonnes de telecom.cdr_raw. Retourne le DataFrame de telecom.cell_performance."""
    base = (cdr
            .withColumn("kpi_date", F.date_format("call_start", "yyyy-MM-dd"))
            .withColumn("zone", F.split("cell_id", "_").getItem(1))
            .withColumn("heure", F.hour("call_start"))
            .withColumn("minute", F.date_trunc("minute", "call_start")))
    # Cache désactivé par défaut : au benchmark (1,9 M de CDR, calcul seul) le cache rendait le calcul 2,5 fois plus
    # lent (13,9 s avec, 5,5 s sans). Parquet est colonnaire : chaque agrégation ne relit que les colonnes dont elle
    # a besoin, ce qui coûte moins cher que de stocker toutes les colonnes en mémoire. --cache permet de comparer.
    if use_cache:
        base = base.cache()

    def count_if(cond):
        return F.sum(cond.cast("int"))

    # 1) Qualité et volume, par cellule et par jour
    daily = base.groupBy("kpi_date", "cell_id", "zone").agg(
        F.count("*").alias("nb_appels"),
        count_if(F.col("status") == "SUCCESS").alias("nb_success"),
        count_if(F.col("status") == "FAILED").alias("nb_failed"),
        count_if(F.col("status") == "DROPPED").alias("nb_dropped"),
        F.round(F.avg(F.when((F.col("call_type") == "VOICE") & (F.col("duration_sec") > 0),
                             F.col("duration_sec"))), 1).alias("duree_moy_voice_sec"),
        F.round(F.sum("data_mb"), 1).alias("data_total_mb"))

    # 2) Pointes : on compte d'abord les appels par minute, puis on garde le maximum
    per_minute = base.groupBy("kpi_date", "cell_id", "minute").count()
    peaks = per_minute.groupBy("kpi_date", "cell_id").agg(
        F.max("count").alias("pic_appels_minute"),
        count_if(F.col("count") > SEUIL_SURCHARGE_APPELS_MIN).alias("minutes_surcharge"))

    # 3) Heure de pointe : fonction de fenêtre = classer les heures de chaque cellule
    per_hour = base.groupBy("kpi_date", "cell_id", "heure").count()
    w_hour = Window.partitionBy("kpi_date", "cell_id").orderBy(F.desc("count"), F.asc("heure"))
    peak_hour = (per_hour.withColumn("rn", F.row_number().over(w_hour))
                 .filter(F.col("rn") == 1)
                 .select("kpi_date", "cell_id", F.col("heure").alias("heure_pointe")))

    keys = ["kpi_date", "cell_id"]
    joined = daily.join(peaks, keys).join(peak_hour, keys)

    # 4) Charge relative et classement des cellules, jour par jour
    w_day = Window.partitionBy("kpi_date")
    ranked = (joined
              .withColumn("indice_charge",
                          F.round(F.col("nb_appels") / F.avg("nb_appels").over(w_day), 2))
              .withColumn("rang_charge", F.rank().over(w_day.orderBy(F.desc("nb_appels"))))
              .withColumn("taux_echec_pct", F.round(F.col("nb_failed") / F.col("nb_appels") * 100, 2))
              .withColumn("taux_coupure_pct",
                          F.round(F.col("nb_dropped") / (F.col("nb_success") + F.col("nb_dropped")) * 100, 2)))

    anomaly = ((F.col("minutes_surcharge") > 0)
               | ((F.col("taux_echec_pct") > SEUIL_ECHEC_PCT)
                  & (F.col("nb_appels") >= MIN_APPELS_POUR_STATUT)))
    return (ranked.withColumn("statut", F.when(anomaly, "ANOMALIE").otherwise("NORMAL"))
            .select("cell_id", "zone", "nb_appels", "nb_failed", "nb_dropped",
                    "taux_echec_pct", "taux_coupure_pct", "duree_moy_voice_sec", "data_total_mb",
                    "pic_appels_minute", "minutes_surcharge", "heure_pointe",
                    "indice_charge", "rang_charge", "statut", "kpi_date"))


def main():
    args = parse_args()
    t0 = time.perf_counter()

    spark = (SparkSession.builder.appName("job_cell_analysis").enableHiveSupport()
             .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
             .config("spark.hadoop.hive.exec.dynamic.partition.mode", "nonstrict")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    spark.sql(DDL)

    cdr = spark.table("telecom.cdr_raw")
    if not args.all:
        day = F.concat_ws("-", "year", "month", "day")
        cdr = cdr.filter(day.between(args.start_date, args.end_date))
        print(f">> Jours traités : {args.start_date} -> {args.end_date}")
    else:
        print(">> Jours traités : tous")

    result = compute_cell_performance(cdr, use_cache=args.cache)
    result.write.mode("overwrite").insertInto("telecom.cell_performance")

    stats = spark.sql("SELECT COUNT(*) AS lignes, COUNT(DISTINCT kpi_date) AS jours, "
                      "COUNT(DISTINCT cell_id) AS cellules, SUM(nb_appels) AS appels, "
                      "SUM(CASE WHEN statut = 'ANOMALIE' THEN 1 ELSE 0 END) AS anomalies "
                      "FROM telecom.cell_performance").first()
    print(f"\n>> Terminé en {time.perf_counter() - t0:.1f} s | table cell_performance : "
          f"{stats.lignes} lignes ({stats.jours} jours x {stats.cellules} cellules), "
          f"{stats.appels} appels, {stats.anomalies} lignes en ANOMALIE")

    print("\n== Les 5 cellules les plus chargées du dernier jour")
    spark.sql("SELECT kpi_date, cell_id, nb_appels, indice_charge, rang_charge, taux_echec_pct, "
              "pic_appels_minute, heure_pointe, statut FROM telecom.cell_performance "
              "WHERE kpi_date = (SELECT MAX(kpi_date) FROM telecom.cell_performance) "
              "ORDER BY rang_charge, cell_id LIMIT 5").show(truncate=False)
    print("== Cellules en ANOMALIE (10 plus récentes)")
    spark.sql("SELECT kpi_date, cell_id, nb_appels, taux_echec_pct, pic_appels_minute, "
              "minutes_surcharge, statut FROM telecom.cell_performance WHERE statut = 'ANOMALIE' "
              "ORDER BY kpi_date DESC, taux_echec_pct DESC LIMIT 10").show(truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()

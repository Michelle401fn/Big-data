"""
job_top_clients : les 100 plus gros clients de chaque semaine (telecom.top_clients).

Deux classements par semaine (lundi -> dimanche) :
  - VOICE : les 100 clients qui ont passé le plus de minutes d'appel (appels établis, durée > 0)
  - DATA  : les 100 clients qui ont consommé le plus de Mo

Un "client" = le numéro appelant (caller_msisdn).

Colonnes : week_start (lundi), type_usage, rang (1 = plus gros), caller_msisdn,
           valeur (minutes pour VOICE, Mo pour DATA), unite, nb_appels, nb_jours_actifs.

Rejouable : relancer une semaine la REMPLACE (pas de doublon).
ATTENTION : une semaine est toujours calculée en entier (lundi -> dimanche). La première
et la dernière semaine des données sont donc souvent incomplètes (moins de 7 jours).

Lancement (par défaut : la dernière semaine terminée) :
  spark-submit job_top_clients.py
  spark-submit job_top_clients.py --date 2026-11-18      # la semaine qui contient ce jour
  spark-submit job_top_clients.py --all                  # toutes les semaines de cdr_raw
"""
import argparse
import os
import time
from datetime import datetime, timedelta, timezone

from pyspark.sql import SparkSession, Window, functions as F

BASE = os.getenv("TELECOMBDA_BASE", "hdfs://namenode:9000/data")
OUT = f"{BASE}/processed/cdr_aggregated"
TOP_N = 100

DDL = f"""
CREATE EXTERNAL TABLE IF NOT EXISTS telecom.top_clients (
  type_usage      STRING,
  rang            INT,
  caller_msisdn   STRING,
  valeur          DOUBLE,
  unite           STRING,
  nb_appels       BIGINT,
  nb_jours_actifs BIGINT
)
PARTITIONED BY (week_start STRING)
STORED AS PARQUET
LOCATION '{OUT}/top_clients'
"""


def monday_of(d):
    return d - timedelta(days=d.weekday())


def parse_args():
    p = argparse.ArgumentParser(description="Top 100 clients par semaine")
    p.add_argument("--date", help="un jour (AAAA-MM-JJ) : on traite la semaine qui le contient")
    p.add_argument("--all", action="store_true", help="toutes les semaines de cdr_raw")
    a = p.parse_args()
    if not a.all:
        if a.date:
            ref = datetime.strptime(a.date, "%Y-%m-%d").date()
        else:  # dernière semaine terminée = la semaine qui contient (aujourd'hui - 7 jours)
            ref = datetime.now(timezone.utc).date() - timedelta(days=7)
        a.week_start = monday_of(ref)
        a.week_end = a.week_start + timedelta(days=6)
    return a


def compute_top_clients(cdr, top_n=TOP_N):
    """cdr : colonnes de telecom.cdr_raw. Retourne le DataFrame de telecom.top_clients."""
    base = (cdr
            .withColumn("week_start", F.date_format(F.date_trunc("week", "call_start"), "yyyy-MM-dd"))
            .withColumn("jour", F.to_date("call_start")))

    voice = (base.filter((F.col("call_type") == "VOICE") & (F.col("duration_sec") > 0))
             .groupBy("week_start", "caller_msisdn")
             .agg(F.round(F.sum("duration_sec") / 60.0, 1).alias("valeur"),
                  F.count("*").alias("nb_appels"),
                  F.countDistinct("jour").alias("nb_jours_actifs"))
             .withColumn("type_usage", F.lit("VOICE"))
             .withColumn("unite", F.lit("minutes")))

    data = (base.filter((F.col("call_type") == "DATA") & (F.col("data_mb") > 0))
            .groupBy("week_start", "caller_msisdn")
            .agg(F.round(F.sum("data_mb"), 1).alias("valeur"),
                 F.count("*").alias("nb_appels"),
                 F.countDistinct("jour").alias("nb_jours_actifs"))
            .withColumn("type_usage", F.lit("DATA"))
            .withColumn("unite", F.lit("Mo")))

    # Fonction de fenêtre : on classe les clients DANS chaque (semaine, type d'usage)
    w = Window.partitionBy("week_start", "type_usage").orderBy(F.desc("valeur"), F.asc("caller_msisdn"))
    ranked = (voice.unionByName(data)
              .withColumn("rang", F.row_number().over(w))
              .filter(F.col("rang") <= top_n))
    return ranked.select("type_usage", "rang", "caller_msisdn", "valeur", "unite",
                         "nb_appels", "nb_jours_actifs", "week_start")  # partition en dernier


def main():
    args = parse_args()
    t0 = time.perf_counter()

    spark = (SparkSession.builder.appName("job_top_clients").enableHiveSupport()
             .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
             .config("spark.hadoop.hive.exec.dynamic.partition.mode", "nonstrict")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    spark.sql(DDL)

    cdr = spark.table("telecom.cdr_raw")
    if not args.all:
        day = F.concat_ws("-", "year", "month", "day")
        cdr = cdr.filter(day.between(str(args.week_start), str(args.week_end)))
        print(f">> Semaine traitée : {args.week_start} (lundi) -> {args.week_end} (dimanche)")
    else:
        print(">> Semaines traitées : toutes")

    result = compute_top_clients(cdr)
    result.write.mode("overwrite").insertInto("telecom.top_clients")

    stats = spark.sql("SELECT COUNT(*) AS lignes, COUNT(DISTINCT week_start) AS semaines "
                      "FROM telecom.top_clients").first()
    print(f"\n>> Terminé en {time.perf_counter() - t0:.1f} s | table top_clients : "
          f"{stats.lignes} lignes sur {stats.semaines} semaine(s)")

    print("\n== Semaines disponibles")
    spark.sql("SELECT week_start, type_usage, COUNT(*) AS nb_clients, MAX(valeur) AS meilleur, "
              "MIN(valeur) AS 100e FROM telecom.top_clients GROUP BY week_start, type_usage "
              "ORDER BY week_start DESC, type_usage").show(truncate=False)
    print("== Top 5 de la dernière semaine")
    spark.sql("SELECT week_start, type_usage, rang, caller_msisdn, valeur, unite, nb_appels, "
              "nb_jours_actifs FROM telecom.top_clients "
              "WHERE week_start = (SELECT MAX(week_start) FROM telecom.top_clients) AND rang <= 5 "
              "ORDER BY type_usage, rang").show(truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()

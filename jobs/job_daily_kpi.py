"""
job_daily_kpi : KPIs réseau journaliers calculés depuis telecom.cdr_raw.

Résultats (tables Hive externes, rangées dans /data/processed/cdr_aggregated/) :
  - telecom.cdr_daily_kpi     : une ligne par jour ET par zone (ville)
  - telecom.cdr_hourly_volume : volume d'appels par jour, heure, zone et type d'appel

Définitions des KPIs (à valider avec l'encadrant) :
  taux_echec_pct      = FAILED  / tous les appels                 x 100
  taux_coupure_pct    = DROPPED / (SUCCESS + DROPPED)             x 100
                        -> parmi les appels réellement établis (un appel qui n'a jamais
                           abouti ne peut pas être "coupé")
  duree_moy_voice_sec = durée moyenne des appels VOICE établis (durée > 0)

Le job est rejouable : relancer un jour déjà calculé REMPLACE ce jour (pas de doublon).

Lancement (par défaut : la veille, comme le fera Airflow chaque nuit à 02h00) :
  spark-submit job_daily_kpi.py
  spark-submit job_daily_kpi.py --date 2026-11-20
  spark-submit job_daily_kpi.py --start-date 2026-10-23 --end-date 2026-11-21
  spark-submit job_daily_kpi.py --all            # tous les jours présents dans cdr_raw
"""
import argparse
import os
import time
from datetime import datetime, timedelta, timezone

from pyspark.sql import SparkSession, functions as F

BASE = os.getenv("TELECOMBDA_BASE", "hdfs://namenode:9000/data")
OUT = f"{BASE}/processed/cdr_aggregated"

DDL_DAILY = f"""
CREATE EXTERNAL TABLE IF NOT EXISTS telecom.cdr_daily_kpi (
  zone                 STRING,
  ville                STRING,
  nb_appels            BIGINT,
  nb_voice             BIGINT,
  nb_data              BIGINT,
  nb_sms               BIGINT,
  nb_success           BIGINT,
  nb_failed            BIGINT,
  nb_dropped           BIGINT,
  taux_echec_pct       DOUBLE,
  taux_coupure_pct     DOUBLE,
  duree_moy_voice_sec  DOUBLE,
  data_total_mb        DOUBLE,
  nb_cellules_actives  BIGINT
)
PARTITIONED BY (kpi_date STRING)
STORED AS PARQUET
LOCATION '{OUT}/daily_kpi'
"""

DDL_HOURLY = f"""
CREATE EXTERNAL TABLE IF NOT EXISTS telecom.cdr_hourly_volume (
  heure       INT,
  zone        STRING,
  call_type   STRING,
  nb_appels   BIGINT
)
PARTITIONED BY (kpi_date STRING)
STORED AS PARQUET
LOCATION '{OUT}/hourly_volume'
"""

# Petite table de référence : code de zone -> ville (10 lignes, donc "broadcast")
ZONES = [("MEK", "Meknès"), ("CAS", "Casablanca"), ("RAB", "Rabat"), ("FES", "Fès"),
         ("MAR", "Marrakech"), ("TNG", "Tanger"), ("AGA", "Agadir"), ("OUJ", "Oujda"),
         ("KEN", "Kénitra"), ("TET", "Tétouan")]


def parse_args():
    p = argparse.ArgumentParser(description="KPIs réseau journaliers")
    p.add_argument("--date", help="un seul jour (AAAA-MM-JJ)")
    p.add_argument("--start-date", help="premier jour (AAAA-MM-JJ)")
    p.add_argument("--end-date", help="dernier jour (AAAA-MM-JJ)")
    p.add_argument("--all", action="store_true", help="tous les jours de cdr_raw")
    a = p.parse_args()
    if a.date:
        a.start_date = a.end_date = a.date
    if not a.all and not a.start_date:
        yesterday = (datetime.now(timezone.utc) - timedelta(days=1)).strftime("%Y-%m-%d")
        a.start_date = a.end_date = yesterday
    if not a.all and not a.end_date:
        a.end_date = a.start_date
    return a


def compute_kpis(cdr, zones):
    """cdr : colonnes de telecom.cdr_raw. Retourne (kpi_journalier, volume_horaire)."""
    enriched = (cdr
                .withColumn("kpi_date", F.date_format("call_start", "yyyy-MM-dd"))
                .withColumn("heure", F.hour("call_start"))
                .withColumn("zone", F.split("cell_id", "_").getItem(1))
                .cache())  # réutilisé par les 2 agrégations : on ne relit pas les fichiers deux fois

    def count_if(cond):
        return F.sum(cond.cast("int"))

    daily = (enriched.groupBy("kpi_date", "zone").agg(
                F.count("*").alias("nb_appels"),
                count_if(F.col("call_type") == "VOICE").alias("nb_voice"),
                count_if(F.col("call_type") == "DATA").alias("nb_data"),
                count_if(F.col("call_type") == "SMS").alias("nb_sms"),
                count_if(F.col("status") == "SUCCESS").alias("nb_success"),
                count_if(F.col("status") == "FAILED").alias("nb_failed"),
                count_if(F.col("status") == "DROPPED").alias("nb_dropped"),
                F.round(F.avg(F.when((F.col("call_type") == "VOICE") & (F.col("duration_sec") > 0),
                                     F.col("duration_sec"))), 1).alias("duree_moy_voice_sec"),
                F.round(F.sum("data_mb"), 1).alias("data_total_mb"),
                F.countDistinct("cell_id").alias("nb_cellules_actives"))
             .join(F.broadcast(zones), "zone", "left")  # petite table -> envoyée à tous les workers
             .withColumn("taux_echec_pct", F.round(F.col("nb_failed") / F.col("nb_appels") * 100, 2))
             .withColumn("taux_coupure_pct",
                         F.round(F.col("nb_dropped") / (F.col("nb_success") + F.col("nb_dropped")) * 100, 2))
             .select("zone", "ville", "nb_appels", "nb_voice", "nb_data", "nb_sms",
                     "nb_success", "nb_failed", "nb_dropped", "taux_echec_pct", "taux_coupure_pct",
                     "duree_moy_voice_sec", "data_total_mb", "nb_cellules_actives",
                     "kpi_date"))  # la colonne de partition doit être la dernière

    hourly = (enriched.groupBy("kpi_date", "heure", "zone", "call_type")
              .agg(F.count("*").alias("nb_appels"))
              .select("heure", "zone", "call_type", "nb_appels", "kpi_date"))
    return daily, hourly


def main():
    args = parse_args()
    t0 = time.perf_counter()

    spark = (SparkSession.builder.appName("job_daily_kpi").enableHiveSupport()
             .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
             .config("spark.hadoop.hive.exec.dynamic.partition.mode", "nonstrict")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    spark.sql(DDL_DAILY)
    spark.sql(DDL_HOURLY)

    cdr = spark.table("telecom.cdr_raw")
    if not args.all:
        # Filtre sur les colonnes de partition : Spark ne lit QUE les dossiers des jours demandés
        day = F.concat_ws("-", "year", "month", "day")
        cdr = cdr.filter(day.between(args.start_date, args.end_date))
        print(f">> Jours traités : {args.start_date} -> {args.end_date}")
    else:
        print(">> Jours traités : tous")

    zones = spark.createDataFrame(ZONES, ["zone", "ville"])
    daily, hourly = compute_kpis(cdr, zones)

    daily.write.mode("overwrite").insertInto("telecom.cdr_daily_kpi")
    hourly.write.mode("overwrite").insertInto("telecom.cdr_hourly_volume")

    n_days = spark.sql("SELECT COUNT(DISTINCT kpi_date) FROM telecom.cdr_daily_kpi").first()[0]
    print(f"\n>> Terminé en {time.perf_counter() - t0:.1f} s | jours disponibles dans cdr_daily_kpi : {n_days}")
    print("\n== Aperçu : 5 lignes les plus récentes de cdr_daily_kpi")
    spark.sql("SELECT kpi_date, zone, ville, nb_appels, taux_echec_pct, taux_coupure_pct, "
              "duree_moy_voice_sec, data_total_mb FROM telecom.cdr_daily_kpi "
              "ORDER BY kpi_date DESC, zone LIMIT 5").show(truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()

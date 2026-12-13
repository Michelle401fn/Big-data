"""
job_dashboard_marts : tables prêtes à l'emploi pour les dashboards Superset (Sprint 4).

Les dashboards lisent surtout les tables déjà produites (cdr_daily_kpi, cell_performance, top_clients,
churn_predictions...). Ce job ajoute ce qui manque pour deux d'entre eux :

  Dashboard Commercial  -> "revenus par zone"
    telecom.client_home_zone   : zone principale de chaque client (celle où il passe le plus d'appels)
    telecom.revenue_by_zone    : clients, revenu mensuel total / moyen et taux de churn, par zone et par contrat

  Dashboard Alertes     -> "historique des incidents" et "MTTR"
    telecom.network_incidents  : les alertes temps réel regroupées en incidents. Une même entité (cellule ou zone)
                                 en alerte de façon continue = UN incident ; il commence à la première fenêtre
                                 anormale et se termine à la fin de la dernière. Durée = temps de rétablissement :
                                 le MTTR (Mean Time To Recover) est la moyenne de ces durées.
                                 Les CALL_TIMEOUT (un appel isolé trop long) ne sont pas des pannes réseau : exclus.

Tables entièrement recalculées à chaque exécution (petits volumes : 7 043 clients, quelques milliers d'alertes).

Lancement :
  spark-submit job_dashboard_marts.py
  spark-submit job_dashboard_marts.py --gap-sec 180
"""
import argparse
import os
import time

from pyspark.sql import SparkSession, Window, functions as F

try:
    from jobs.job_daily_kpi import ZONES
except ImportError:  # exécution depuis jobs/ (tests)
    from job_daily_kpi import ZONES

BASE = os.getenv("TELECOMBDA_BASE", "hdfs://namenode:9000/data")
OUT = f"{BASE}/processed/dashboards"
GAP_SEC = 120            # deux alertes d'une même entité à moins de 2 min d'écart = même incident
INCIDENT_TYPES = ["CELL_OVERLOAD", "HIGH_FAILURE_RATE", "DATA_PEAK"]

DDL_HOME_ZONE = f"""
CREATE EXTERNAL TABLE IF NOT EXISTS telecom.client_home_zone (
  caller_msisdn   STRING,
  zone            STRING,
  ville           STRING,
  nb_appels_zone  BIGINT,
  nb_appels_total BIGINT,
  part_zone_pct   DOUBLE
)
STORED AS PARQUET
LOCATION '{OUT}/client_home_zone'
"""

DDL_REVENUE = f"""
CREATE EXTERNAL TABLE IF NOT EXISTS telecom.revenue_by_zone (
  zone                  STRING,
  ville                 STRING,
  contract              STRING,
  nb_clients            BIGINT,
  revenu_mensuel_total  DOUBLE,
  revenu_mensuel_moyen  DOUBLE,
  nb_churn              BIGINT,
  taux_churn_pct        DOUBLE,
  revenu_perdu_churn    DOUBLE
)
STORED AS PARQUET
LOCATION '{OUT}/revenue_by_zone'
"""

DDL_INCIDENTS = f"""
CREATE EXTERNAL TABLE IF NOT EXISTS telecom.network_incidents (
  incident_id    STRING,
  alert_type     STRING,
  severity       STRING,
  entity_type    STRING,
  entity_id      STRING,
  zone           STRING,
  debut          TIMESTAMP,
  fin            TIMESTAMP,
  duree_sec      DOUBLE,
  nb_alertes     BIGINT,
  metric_max     DOUBLE,
  threshold      DOUBLE,
  statut         STRING,
  incident_date  STRING
)
STORED AS PARQUET
LOCATION '{OUT}/network_incidents'
"""


# --------------------------------------------------------------------------- Commercial
def zones_df(spark):
    return spark.createDataFrame(ZONES, ["zone", "ville"])


def home_zone(cdr, zones):
    """Zone principale de chaque appelant = zone de cellule la plus fréquente (égalité : ordre alphabétique)."""
    par_zone = (cdr.withColumn("zone", F.split("cell_id", "_")[1])
                .groupBy("caller_msisdn", "zone").agg(F.count("*").alias("nb_appels_zone")))
    w = Window.partitionBy("caller_msisdn").orderBy(F.desc("nb_appels_zone"), "zone")
    total = Window.partitionBy("caller_msisdn")
    return (par_zone
            .withColumn("nb_appels_total", F.sum("nb_appels_zone").over(total))
            .withColumn("rang", F.row_number().over(w))
            .filter("rang = 1")
            .join(F.broadcast(zones), "zone", "left")
            .withColumn("part_zone_pct", F.round(F.col("nb_appels_zone") / F.col("nb_appels_total") * 100, 1))
            .select("caller_msisdn", "zone", "ville", "nb_appels_zone", "nb_appels_total", "part_zone_pct"))


def revenue_by_zone(home, profile):
    """Revenu mensuel (monthly_charges) agrégé par zone principale et par type de contrat."""
    joined = profile.select("caller_msisdn", "contract", "monthly_charges", "churn_label").join(
        home.select("caller_msisdn", "zone", "ville"), "caller_msisdn")
    return (joined.groupBy("zone", "ville", "contract").agg(
                F.count("*").alias("nb_clients"),
                F.round(F.sum("monthly_charges"), 2).alias("revenu_mensuel_total"),
                F.round(F.avg("monthly_charges"), 2).alias("revenu_mensuel_moyen"),
                F.sum("churn_label").cast("bigint").alias("nb_churn"),
                F.round(F.avg("churn_label") * 100, 1).alias("taux_churn_pct"),
                F.round(F.sum(F.when(F.col("churn_label") == 1, F.col("monthly_charges")).otherwise(0.0)), 2)
                .alias("revenu_perdu_churn"))
            .select("zone", "ville", "contract", "nb_clients", "revenu_mensuel_total", "revenu_mensuel_moyen",
                    "nb_churn", "taux_churn_pct", "revenu_perdu_churn"))


# --------------------------------------------------------------------------- Alertes / MTTR
def build_incidents(alerts, gap_sec=GAP_SEC, now=None):
    """Regroupe les alertes réseau en incidents (une suite d'alertes rapprochées sur la même entité).

    now : instant de référence pour le statut (EN_COURS si la dernière alerte date de moins de gap_sec).
    """
    now = F.current_timestamp() if now is None else F.lit(now).cast("timestamp")
    a = alerts.filter(F.col("alert_type").isin(INCIDENT_TYPES))
    w = Window.partitionBy("alert_type", "entity_id").orderBy("window_start", "window_end")
    prev_end = F.max("window_end").over(w.rowsBetween(Window.unboundedPreceding, -1))
    nouveau = (prev_end.isNull()
               | (F.col("window_start").cast("long") > prev_end.cast("long") + F.lit(gap_sec))).cast("int")
    tagged = (a.withColumn("nouveau", nouveau)
              .withColumn("seq", F.sum("nouveau").over(w.rowsBetween(Window.unboundedPreceding, 0))))
    inc = tagged.groupBy("alert_type", "entity_id", "seq").agg(
        F.first("severity").alias("severity"), F.first("entity_type").alias("entity_type"),
        F.first("zone").alias("zone"), F.min("window_start").alias("debut"), F.max("window_end").alias("fin"),
        F.countDistinct("alert_id").alias("nb_alertes"), F.max("metric_value").alias("metric_max"),
        F.max("threshold").alias("threshold"))
    return (inc
            .withColumn("duree_sec", (F.col("fin").cast("long") - F.col("debut").cast("long")).cast("double"))
            .withColumn("statut", F.when(now.cast("long") - F.col("fin").cast("long") <= gap_sec, "EN_COURS")
                        .otherwise("RESOLU"))
            .withColumn("incident_id", F.substring(F.sha2(F.concat_ws(
                "|", "alert_type", "entity_id", F.col("debut").cast("string")), 256), 1, 16))
            .withColumn("incident_date", F.date_format("debut", "yyyy-MM-dd"))
            .select("incident_id", "alert_type", "severity", "entity_type", "entity_id", "zone", "debut", "fin",
                    "duree_sec", "nb_alertes", "metric_max", "threshold", "statut", "incident_date"))


# --------------------------------------------------------------------------- main
def parse_args():
    p = argparse.ArgumentParser(description="Tables des dashboards Superset (revenus par zone, incidents/MTTR)")
    p.add_argument("--gap-sec", type=int, default=GAP_SEC, help="écart max entre 2 alertes d'un même incident")
    return p.parse_args()


def main():
    args = parse_args()
    t0 = time.perf_counter()
    spark = (SparkSession.builder.appName("job_dashboard_marts").enableHiveSupport().getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    spark.sql("CREATE DATABASE IF NOT EXISTS telecom")
    for ddl in (DDL_HOME_ZONE, DDL_REVENUE, DDL_INCIDENTS):
        spark.sql(ddl)

    home = home_zone(spark.table("telecom.cdr_raw"), zones_df(spark)).cache()
    home.write.insertInto("telecom.client_home_zone", overwrite=True)
    if spark.catalog.tableExists("telecom.client_profile"):
        revenue_by_zone(home, spark.table("telecom.client_profile")) \
            .write.insertInto("telecom.revenue_by_zone", overwrite=True)
    else:
        print(">> telecom.client_profile absente : revenue_by_zone non calculée")

    if spark.catalog.tableExists("telecom.realtime_alerts"):
        build_incidents(spark.table("telecom.realtime_alerts"), args.gap_sec) \
            .write.insertInto("telecom.network_incidents", overwrite=True)
    else:
        print(">> telecom.realtime_alerts absente (lancer le streaming) : network_incidents vide")

    print(f"\n>> Terminé en {time.perf_counter() - t0:.1f} s")
    print("== Revenus par zone (tous contrats)")
    spark.sql("SELECT ville, SUM(nb_clients) AS clients, ROUND(SUM(revenu_mensuel_total)) AS revenu_mensuel, "
              "ROUND(SUM(nb_churn) / SUM(nb_clients) * 100, 1) AS churn_pct FROM telecom.revenue_by_zone "
              "GROUP BY ville ORDER BY revenu_mensuel DESC").show(truncate=False)
    print("== Incidents réseau et MTTR")
    spark.sql("SELECT alert_type, COUNT(*) AS incidents, ROUND(AVG(duree_sec) / 60, 1) AS mttr_min, "
              "SUM(nb_alertes) AS alertes FROM telecom.network_incidents GROUP BY alert_type "
              "ORDER BY incidents DESC").show(truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()
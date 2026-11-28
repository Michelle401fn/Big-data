"""
Étape 2 du Sprint 2 : crée la table Hive externe telecom.cdr_raw sur les fichiers Parquet
écrits par job_cdr_ingestion, puis lance quelques requêtes de contrôle.

Une table EXTERNE ne contient pas les données : elle ne fait que les "décrire".
Si on la supprime, les fichiers dans HDFS restent intacts.

MSCK REPAIR TABLE : Hive ne découvre pas tout seul les nouveaux dossiers year=/month=/day=.
Cette commande les enregistre. Elle sera relancée après chaque ingestion (DAG Airflow).

Lancement :
  docker exec spark-master spark-submit /opt/telecombda/jobs/setup_cdr_raw.py
"""
import os

from pyspark.sql import SparkSession

BASE = os.getenv("TELECOMBDA_BASE", "hdfs://namenode:9000/data")
RAW_PATH = f"{BASE}/raw/cdr"

DDL = f"""
CREATE EXTERNAL TABLE IF NOT EXISTS telecom.cdr_raw (
  call_id        STRING,
  caller_msisdn  STRING,
  callee_msisdn  STRING,
  call_start     TIMESTAMP,
  duration_sec   INT,
  cell_id        STRING,
  call_type      STRING,
  status         STRING,
  data_mb        DOUBLE,
  ingested_at    TIMESTAMP
)
PARTITIONED BY (year STRING, month STRING, day STRING)
STORED AS PARQUET
LOCATION '{RAW_PATH}'
"""

QUERIES = [
    ("Nombre total d'appels valides",
     "SELECT COUNT(*) AS total_appels FROM telecom.cdr_raw"),
    ("Appels par type et par statut",
     "SELECT call_type, status, COUNT(*) AS nb_appels FROM telecom.cdr_raw "
     "GROUP BY call_type, status ORDER BY call_type, status"),
    ("Les 5 cellules les plus sollicitées",
     "SELECT cell_id, COUNT(*) AS nb_appels FROM telecom.cdr_raw "
     "GROUP BY cell_id ORDER BY nb_appels DESC LIMIT 5"),
    ("Activité des 5 derniers jours",
     "SELECT year, month, day, COUNT(*) AS nb_appels, ROUND(AVG(duration_sec), 1) AS duree_moy_sec "
     "FROM telecom.cdr_raw GROUP BY year, month, day "
     "ORDER BY year DESC, month DESC, day DESC LIMIT 5"),
]


def main():
    spark = SparkSession.builder.appName("setup_cdr_raw").enableHiveSupport().getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    spark.sql("CREATE DATABASE IF NOT EXISTS telecom")
    spark.sql(DDL)
    spark.sql("MSCK REPAIR TABLE telecom.cdr_raw")

    n_partitions = spark.sql("SHOW PARTITIONS telecom.cdr_raw").count()
    print(f"\n>> Table telecom.cdr_raw prête : {n_partitions} partitions (jours) enregistrées")

    for title, query in QUERIES:
        print(f"\n== {title}")
        spark.sql(query).show(truncate=False)

    spark.stop()


if __name__ == "__main__":
    main()

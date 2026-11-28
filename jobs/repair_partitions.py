"""
repair_partitions : enregistre dans Hive les nouveaux dossiers year=/month=/day= de telecom.cdr_raw.

Pourquoi ? job_cdr_ingestion écrit de nouveaux fichiers Parquet dans HDFS, mais Hive ne s'en aperçoit pas tout
seul : sans MSCK REPAIR TABLE, les jobs suivants ne verraient pas les nouveaux jours. C'est la 2e tâche du DAG
d'ingestion (la version courte de setup_cdr_raw.py : pas de requêtes de contrôle, donc plus rapide).

Lancement : spark-submit repair_partitions.py
"""
from pyspark.sql import SparkSession


def main():
    spark = SparkSession.builder.appName("repair_partitions").enableHiveSupport().getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark.sql("MSCK REPAIR TABLE telecom.cdr_raw")
    n = spark.sql("SHOW PARTITIONS telecom.cdr_raw").count()
    print(f">> telecom.cdr_raw : {n} partitions (jours) enregistrées")
    spark.stop()


if __name__ == "__main__":
    main()

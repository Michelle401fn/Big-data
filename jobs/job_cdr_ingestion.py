"""
job_cdr_ingestion : Kafka (cdr-events) -> nettoyage -> HDFS (Parquet partitionné par date).

Ce que fait le job, dans l'ordre :
  1. lit les NOUVEAUX messages du topic Kafka cdr-events ;
  2. lit chaque message (JSON) et applique les règles de qualité du cahier des charges ;
  3. écrit les appels valides dans  /data/raw/cdr/year=AAAA/month=MM/day=JJ/  (Parquet) ;
  4. écrit les appels rejetés (avec la raison) dans /data/rejected/cdr/ : rien n'est perdu en silence.

Chaque exécution reprend là où la précédente s'est arrêtée (checkpoint), donc on peut le
lancer toutes les heures (Airflow, Sprint 2) sans traiter deux fois le même message.

Lancement :
  docker exec spark-master spark-submit /opt/telecombda/jobs/job_cdr_ingestion.py
"""
import os

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

BASE = os.getenv("TELECOMBDA_BASE", "hdfs://namenode:9000/data")
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:29092")
TOPIC = os.getenv("CDR_TOPIC", "cdr-events")

RAW_PATH = f"{BASE}/raw/cdr"
REJECTED_PATH = f"{BASE}/rejected/cdr"
CHECKPOINT_PATH = f"{BASE}/checkpoints/cdr_ingestion"

MSISDN_REGEX = r"^0[67][0-9]{8}$"  # 10 chiffres commençant par 06 ou 07

SCHEMA = StructType([
    StructField("call_id", StringType()),
    StructField("caller_msisdn", StringType()),
    StructField("callee_msisdn", StringType()),
    StructField("call_start", StringType()),
    StructField("duration_sec", IntegerType()),
    StructField("cell_id", StringType()),
    StructField("call_type", StringType()),
    StructField("status", StringType()),
    StructField("data_mb", DoubleType()),
])


def parse_and_validate(df):
    """df : une colonne 'value' (le JSON du message, en texte).

    Retourne un DataFrame avec les colonnes du CDR, call_ts (date typée),
    reject_reason (NULL si l'appel est valide) et raw_json (message d'origine).
    """
    c = (df.select(F.col("value").alias("raw_json"),
                   F.from_json(F.col("value"), SCHEMA).alias("r"))
           .select("raw_json", "r.*")
           .withColumn("call_ts", F.to_timestamp("call_start", "yyyy-MM-dd HH:mm:ss")))

    reason = (
        F.when(F.col("call_id").isNull(), "json_invalide_ou_call_id_manquant")
         .when(F.col("caller_msisdn").isNull(), "caller_manquant")
         .when(~F.col("caller_msisdn").rlike(MSISDN_REGEX), "caller_format_invalide")
         .when(F.col("callee_msisdn").isNull() | ~F.col("callee_msisdn").rlike(MSISDN_REGEX),
               "callee_invalide")
         .when(F.col("call_ts").isNull(), "date_invalide")
         .when(F.col("duration_sec").isNull() | (F.col("duration_sec") < 0)
               | (F.col("duration_sec") > 14400), "duree_hors_limites")
         .when(F.col("data_mb").isNull() | (F.col("data_mb") < 0)
               | (F.col("data_mb") > 10000), "data_hors_limites")
         .when(F.col("call_type").isNull()
               | ~F.col("call_type").isin("VOICE", "DATA", "SMS"), "type_invalide")
         .when(F.col("status").isNull()
               | ~F.col("status").isin("SUCCESS", "FAILED", "DROPPED"), "statut_invalide")
         .when(F.col("cell_id").isNull(), "cellule_manquante")
    )
    return c.withColumn("reject_reason", reason)


def process_batch(batch_df, batch_id):
    """Traite un lot de messages : sépare valides / rejetés et écrit dans HDFS."""
    if batch_df.isEmpty():
        print(f"[lot {batch_id}] aucun nouveau message")
        return

    checked = parse_and_validate(batch_df).persist()  # évite de relire Kafka à chaque action
    ingested_at = F.current_timestamp()

    valid = (checked.filter(F.col("reject_reason").isNull())
             .dropDuplicates(["call_id"])
             .select("call_id", "caller_msisdn", "callee_msisdn",
                     F.col("call_ts").alias("call_start"),
                     "duration_sec", "cell_id", "call_type", "status", "data_mb",
                     ingested_at.alias("ingested_at"),
                     # partitions = date de l'APPEL (pas de l'arrivée), au format 2026 / 10 / 01
                     F.date_format("call_ts", "yyyy").alias("year"),
                     F.date_format("call_ts", "MM").alias("month"),
                     F.date_format("call_ts", "dd").alias("day")))

    rejected = (checked.filter(F.col("reject_reason").isNotNull())
                .select("raw_json", "reject_reason", ingested_at.alias("ingested_at")))

    n_total = checked.count()
    n_rejected = rejected.count()
    n_valid = valid.count()

    valid.write.mode("append").partitionBy("year", "month", "day").parquet(RAW_PATH)
    if n_rejected:
        rejected.write.mode("append").parquet(REJECTED_PATH)

    print(f"[lot {batch_id}] reçus={n_total} | valides écrits={n_valid} | "
          f"rejetés={n_rejected} | doublons ignorés={n_total - n_rejected - n_valid}")
    checked.unpersist()


def main():
    spark = SparkSession.builder.appName("job_cdr_ingestion").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")  # moins de bruit dans le terminal

    stream = (spark.readStream.format("kafka")
              .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
              .option("subscribe", TOPIC)
              .option("startingOffsets", "earliest")  # utilisé seulement à la 1re exécution
              .option("failOnDataLoss", "false")
              .load()
              .select(F.col("value").cast("string").alias("value")))

    query = (stream.writeStream
             .foreachBatch(process_batch)
             .option("checkpointLocation", CHECKPOINT_PATH)
             .trigger(availableNow=True)  # traite tout ce qui est nouveau, puis s'arrête
             .start())
    query.awaitTermination()
    spark.stop()


if __name__ == "__main__":
    main()

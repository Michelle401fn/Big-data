"""
job_stream_alerts : détection d'anomalies réseau EN TEMPS RÉEL (Sprint 3, BF4, cahier des charges §4.4).

Spark Structured Streaming lit le topic Kafka cdr-events en continu (un micro-lot toutes les 2 s) et applique
4 règles de détection. Chaque alerte est :
  - publiée dans le topic Kafka  network-alerts   (chemin RAPIDE : c'est lui qui compte pour la latence < 5 s)
  - affichée dans le terminal
  - archivée dans HDFS toutes les 30 s par une requête séparée qui relit network-alerts (chemin LENT, hors du
    chemin critique) -> /data/alerts/realtime/alert_date=AAAA-MM-JJ/  (table Hive telecom.realtime_alerts)

Les 4 règles (seuils modifiables en argument) :
  CELL_OVERLOAD      cellule avec plus de 500 appels sur 1 minute                   -> CRITIQUE
  HIGH_FAILURE_RATE  plus de 15 % d'appels FAILED sur une fenêtre glissante de 5 min -> ALERTE
                     (au moins 100 appels : avec 30 appels, une cellule NORMALE à 5 % d'échecs dépasse 15 % par
                     hasard 1,6 fois sur 100 -> des dizaines de fausses alertes ; avec 100 appels : 4 sur 100 000)
  DATA_PEAK          plus de 1 TB de données consommées dans l'heure sur une zone   -> ALERTE
  CALL_TIMEOUT       appel voix d'une durée anormale (>= 1 h)                       -> INFO

Latence : chaque alerte porte latency_sec = instant de détection - dernier appel pris en compte.
Objectif du cahier des charges : moins de 5 secondes.

Anti-répétition : une même entité (cellule, zone) ne déclenche pas deux fois la même alerte en moins de
COOLDOWN_SEC secondes (sinon une panne de 2 min produirait une alerte toutes les 2 s).

Les appels invalides sont écartés avec EXACTEMENT les mêmes règles qualité que l'ingestion batch
(job_cdr_ingestion.parse_and_validate) : batch et temps réel voient les mêmes données.

Lancement (le job tourne en continu, Ctrl+C pour l'arrêter) — mode recommandé, faible latence :
  docker exec -it spark-master spark-submit --master "local[3]" --driver-memory 2g \
      /opt/telecombda/jobs/job_stream_alerts.py --checkpoint-dir file:///tmp/stream_alerts

Pourquoi --master local[3] + points de reprise sur disque local ? En mode cluster, les 4 requêtes avec état écrivent
leurs points de reprise dans HDFS à CHAQUE micro-lot (toutes les 2 s) : dans Docker sous Windows, ces petites écritures
sont lentes et les micro-lots prennent du retard (latence mesurée : 5 à 55 s). Sur disque local : ~2 s.
Le volume (10 000 appels/min, ~170/s) tient largement sur un nœud ; les alertes restent publiées dans Kafka et
archivées dans HDFS. En production, on dédierait des machines au streaming avec un stockage rapide.
"""
import argparse
import os
import sys
import time

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType, TimestampType

try:                                       # dans les conteneurs : PYTHONPATH=/opt/telecombda
    from jobs.job_cdr_ingestion import parse_and_validate
except ImportError:                        # exécution directe depuis jobs/ (ou tests)
    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
    from job_cdr_ingestion import parse_and_validate

BASE = os.getenv("TELECOMBDA_BASE", "hdfs://namenode:9000/data")
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:29092")
TOPIC_IN = os.getenv("CDR_TOPIC", "cdr-events")
TOPIC_OUT = os.getenv("ALERT_TOPIC", "network-alerts")

ALERTS_PATH = f"{BASE}/alerts/realtime"
CHECKPOINT_ROOT = f"{BASE}/checkpoints/stream_alerts"
ARCHIVE_TRIGGER_SEC = 30         # archivage HDFS : toutes les 30 s (hors chemin critique)

# Seuils du cahier des charges (§4.4)
SEUIL_SURCHARGE = 500            # appels par minute et par cellule
SEUIL_ECHEC_PCT = 15.0           # % d'appels FAILED sur 5 minutes
MIN_APPELS_ECHEC = 100           # en dessous, le taux n'est pas statistiquement significatif
SEUIL_DATA_MB = 1024 * 1024      # 1 TB par heure et par zone
SEUIL_TIMEOUT_SEC = 3600         # appel voix d'au moins 1 heure

# Délai minimal (secondes) avant de republier la même alerte pour la même entité
COOLDOWN_SEC = {"CELL_OVERLOAD": 60, "HIGH_FAILURE_RATE": 60, "DATA_PEAK": 600, "CALL_TIMEOUT": 0}

ALERT_COLUMNS = ["alert_id", "alert_type", "severity", "entity_type", "entity_id", "zone",
                 "window_start", "window_end", "metric_value", "threshold", "message", "last_event_ts"]

# Schéma d'une alerte publiée dans network-alerts (utilisé par l'archivage)
ALERT_SCHEMA = StructType([StructField(c, t) for c, t in [
    ("alert_id", StringType()), ("alert_type", StringType()), ("severity", StringType()),
    ("entity_type", StringType()), ("entity_id", StringType()), ("zone", StringType()),
    ("window_start", TimestampType()), ("window_end", TimestampType()), ("metric_value", DoubleType()),
    ("threshold", DoubleType()), ("message", StringType()), ("last_event_ts", TimestampType()),
    ("detected_at", TimestampType()), ("latency_sec", DoubleType())]])

DDL = f"""
CREATE EXTERNAL TABLE IF NOT EXISTS telecom.realtime_alerts (
  alert_id       STRING,
  alert_type     STRING,
  severity       STRING,
  entity_type    STRING,
  entity_id      STRING,
  zone           STRING,
  window_start   TIMESTAMP,
  window_end     TIMESTAMP,
  metric_value   DOUBLE,
  threshold      DOUBLE,
  message        STRING,
  last_event_ts  TIMESTAMP,
  detected_at    TIMESTAMP,
  latency_sec    DOUBLE
)
PARTITIONED BY (alert_date STRING)
STORED AS PARQUET
LOCATION '{ALERTS_PATH}'
"""


# --------------------------------------------------------------------------- #
# Lecture des événements
# --------------------------------------------------------------------------- #
def parse_events(raw):
    """raw : une colonne 'value' (JSON du CDR, en texte). Retourne les appels VALIDES + la zone (MEK, CAS...)."""
    return (parse_and_validate(raw)
            .filter(F.col("reject_reason").isNull())
            .select("call_id", "caller_msisdn", "cell_id", "call_type", "status", "duration_sec", "data_mb",
                    "call_ts", F.split("cell_id", "_").getItem(1).alias("zone")))


# --------------------------------------------------------------------------- #
# Les 4 règles de détection
# Chaque fonction marche sur un DataFrame en flux (streaming) comme sur un DataFrame classique (tests).
# --------------------------------------------------------------------------- #
def _alert_id(*parts):
    """Identifiant stable : la même anomalie (même règle, même entité, même fenêtre) garde le même identifiant."""
    return F.sha2(F.concat_ws("|", *parts), 256).substr(1, 16)


def detect_overload(events, seuil=SEUIL_SURCHARGE):
    agg = (events.withWatermark("call_ts", "2 minutes")
           .groupBy(F.window("call_ts", "1 minute"), "cell_id", "zone")
           .agg(F.count("*").alias("nb_appels"), F.max("call_ts").alias("last_event_ts")))
    return (agg.filter(F.col("nb_appels") > seuil)
            .select(_alert_id(F.lit("CELL_OVERLOAD"), "cell_id", F.col("window.start").cast("string")).alias("alert_id"),
                    F.lit("CELL_OVERLOAD").alias("alert_type"), F.lit("CRITIQUE").alias("severity"),
                    F.lit("CELL").alias("entity_type"), F.col("cell_id").alias("entity_id"), "zone",
                    F.col("window.start").alias("window_start"), F.col("window.end").alias("window_end"),
                    F.col("nb_appels").cast("double").alias("metric_value"), F.lit(float(seuil)).alias("threshold"),
                    F.format_string("Surcharge : %d appels/min sur %s (seuil %d)", "nb_appels", "cell_id",
                                    F.lit(seuil)).alias("message"),
                    "last_event_ts"))


def detect_failure_rate(events, seuil_pct=SEUIL_ECHEC_PCT, min_appels=MIN_APPELS_ECHEC):
    agg = (events.withWatermark("call_ts", "2 minutes")
           .groupBy(F.window("call_ts", "5 minutes", "1 minute"), "cell_id", "zone")
           .agg(F.count("*").alias("nb_appels"),
                F.sum((F.col("status") == "FAILED").cast("int")).alias("nb_failed"),
                F.max("call_ts").alias("last_event_ts"))
           .withColumn("taux_echec_pct", F.round(F.col("nb_failed") / F.col("nb_appels") * 100, 2)))
    return (agg.filter((F.col("nb_appels") >= min_appels) & (F.col("taux_echec_pct") > seuil_pct))
            .select(_alert_id(F.lit("HIGH_FAILURE_RATE"), "cell_id", F.col("window.start").cast("string")).alias("alert_id"),
                    F.lit("HIGH_FAILURE_RATE").alias("alert_type"), F.lit("ALERTE").alias("severity"),
                    F.lit("CELL").alias("entity_type"), F.col("cell_id").alias("entity_id"), "zone",
                    F.col("window.start").alias("window_start"), F.col("window.end").alias("window_end"),
                    F.col("taux_echec_pct").alias("metric_value"), F.lit(float(seuil_pct)).alias("threshold"),
                    F.format_string("Taux d'échec %.1f %% sur %s (%d appels en 5 min, seuil %.0f %%)",
                                    "taux_echec_pct", "cell_id", "nb_appels", F.lit(seuil_pct)).alias("message"),
                    "last_event_ts"))


def detect_data_peak(events, seuil_mb=SEUIL_DATA_MB):
    agg = (events.withWatermark("call_ts", "10 minutes")
           .groupBy(F.window("call_ts", "1 hour"), "zone")   # fenêtre fixe : 1 seule fenêtre par appel (léger)
           .agg(F.sum("data_mb").alias("data_mb"), F.max("call_ts").alias("last_event_ts")))
    return (agg.filter(F.col("data_mb") > seuil_mb)
            .select(_alert_id(F.lit("DATA_PEAK"), "zone", F.col("window.start").cast("string")).alias("alert_id"),
                    F.lit("DATA_PEAK").alias("alert_type"), F.lit("ALERTE").alias("severity"),
                    F.lit("ZONE").alias("entity_type"), F.col("zone").alias("entity_id"), "zone",
                    F.col("window.start").alias("window_start"), F.col("window.end").alias("window_end"),
                    F.round("data_mb", 1).alias("metric_value"), F.lit(float(seuil_mb)).alias("threshold"),
                    F.format_string("Pic DATA : %.0f MB dans l'heure sur la zone %s (seuil %.0f MB)",
                                    "data_mb", "zone", F.lit(float(seuil_mb))).alias("message"),
                    "last_event_ts"))


def detect_timeouts(events, seuil_sec=SEUIL_TIMEOUT_SEC):
    """Règle sans état : chaque appel voix trop long déclenche une alerte."""
    return (events.filter((F.col("call_type") == "VOICE") & (F.col("duration_sec") >= seuil_sec))
            .select(_alert_id(F.lit("CALL_TIMEOUT"), "call_id").alias("alert_id"),
                    F.lit("CALL_TIMEOUT").alias("alert_type"), F.lit("INFO").alias("severity"),
                    F.lit("CALL").alias("entity_type"), F.col("call_id").alias("entity_id"), "zone",
                    F.col("call_ts").alias("window_start"), F.col("call_ts").alias("window_end"),
                    F.col("duration_sec").cast("double").alias("metric_value"),
                    F.lit(float(seuil_sec)).alias("threshold"),
                    F.format_string("Appel anormalement long : %d s sur %s", "duration_sec", "cell_id").alias("message"),
                    F.col("call_ts").alias("last_event_ts")))


# --------------------------------------------------------------------------- #
# Émission des alertes (appelée pour chaque micro-lot)
# --------------------------------------------------------------------------- #
def add_detection_info(alerts):
    """Ajoute l'instant de détection et la latence (secondes entre le dernier appel et la détection)."""
    return (alerts.withColumn("detected_at", F.current_timestamp())
            .withColumn("latency_sec",
                        F.round(F.col("detected_at").cast("double") - F.col("last_event_ts").cast("double"), 1)))


def make_emitter(sinks, alerts_path=ALERTS_PATH, kafka_bootstrap=KAFKA_BOOTSTRAP, topic=TOPIC_OUT,
                 cooldown=None, clock=time.time):
    """Fabrique la fonction appelée à chaque micro-lot (foreachBatch).

    En mode "update", Spark renvoie une fenêtre à chaque fois que son compteur change, et une fenêtre glissante
    de 5 min existe en 5 exemplaires : sans filtre, une panne produirait une alerte toutes les 2 s. Deux filtres :
      - un alert_id déjà publié ne l'est plus jamais ;
      - une même (règle, entité) n'est pas republiée avant COOLDOWN_SEC secondes.
    Ces mémoires vivent dans le driver : après un redémarrage, une panne en cours peut être republiée une fois.
    """
    cooldown = COOLDOWN_SEC if cooldown is None else cooldown
    seen, last_sent = set(), {}

    def emit(batch_df, batch_id):
        rows = batch_df.select("alert_id", "alert_type", "entity_id").distinct().collect()   # quelques lignes
        now, keep = clock(), set()
        for r in sorted(rows, key=lambda r: r.alert_id):
            key = (r.alert_type, r.entity_id)
            if r.alert_id in seen or now - last_sent.get(key, -1e18) < cooldown.get(r.alert_type, 0):
                continue
            keep.add(r.alert_id)
            seen.add(r.alert_id)
            last_sent[key] = now
        if not keep:
            return
        alerts = add_detection_info(batch_df.filter(F.col("alert_id").isin(list(keep)))
                                    .dropDuplicates(["alert_id"])).persist()

        if "kafka" in sinks:                                   # chemin rapide
            (alerts.select(F.col("entity_id").alias("key"),
                           F.to_json(F.struct(*[F.col(c) for c in alerts.columns])).alias("value"))
             .write.format("kafka").option("kafka.bootstrap.servers", kafka_bootstrap)
             .option("topic", topic).save())
        if "console" in sinks:
            for a in alerts.orderBy("detected_at").collect():
                print(f"[{a.detected_at:%H:%M:%S}] {a.severity:<8} {a.alert_type:<17} {a.message} "
                      f"| latence {a.latency_sec} s", flush=True)
        if "hdfs" in sinks:                                    # écriture directe (sans Kafka : tests, dépannage)
            write_archive(alerts, alerts_path)
        alerts.unpersist()

    return emit


_KNOWN_PARTITIONS = set()


def write_archive(alerts, alerts_path=ALERTS_PATH):
    """Ajoute des alertes (colonnes de ALERT_SCHEMA) à l'archive Parquet et déclare les nouveaux jours à Hive."""
    out = alerts.withColumn("alert_date", F.date_format("detected_at", "yyyy-MM-dd"))
    out.write.mode("append").partitionBy("alert_date").parquet(alerts_path)
    spark = alerts.sparkSession
    if spark.catalog.tableExists("telecom.realtime_alerts"):
        for (d,) in out.select("alert_date").distinct().collect():
            if d not in _KNOWN_PARTITIONS:                     # 1 seul aller-retour au metastore par jour
                spark.sql(f"ALTER TABLE telecom.realtime_alerts ADD IF NOT EXISTS PARTITION (alert_date='{d}')")
                _KNOWN_PARTITIONS.add(d)


def archive_batch(batch_df, batch_id, alerts_path=ALERTS_PATH):
    """Requête d'archivage : batch_df = messages JSON du topic network-alerts (colonne 'value')."""
    alerts = (batch_df.select(F.from_json("value", ALERT_SCHEMA).alias("a")).select("a.*")
              .filter(F.col("alert_id").isNotNull()))
    if alerts.isEmpty():
        return
    write_archive(alerts, alerts_path)


RULES = {  # nom de la requête -> (fonction, mode de sortie)
    "overload": (detect_overload, "update"),
    "failure_rate": (detect_failure_rate, "update"),
    "data_peak": (detect_data_peak, "update"),
    "timeouts": (detect_timeouts, "append"),
}


def build_rules(events, args):
    return {
        "overload": detect_overload(events, args.seuil_surcharge),
        "failure_rate": detect_failure_rate(events, args.seuil_echec_pct, args.min_appels_echec),
        "data_peak": detect_data_peak(events, args.seuil_data_mb),
        "timeouts": detect_timeouts(events, args.seuil_timeout_sec),
    }


def parse_args(argv=None):
    p = argparse.ArgumentParser(description="Détection d'anomalies réseau en temps réel")
    p.add_argument("--trigger", type=int, default=2, help="secondes entre deux micro-lots")
    p.add_argument("--sinks", default="kafka,hdfs,console", help="destinations : kafka, hdfs, console")
    p.add_argument("--seuil-surcharge", type=int, default=SEUIL_SURCHARGE)
    p.add_argument("--seuil-echec-pct", type=float, default=SEUIL_ECHEC_PCT)
    p.add_argument("--min-appels-echec", type=int, default=MIN_APPELS_ECHEC)
    p.add_argument("--seuil-data-mb", type=float, default=SEUIL_DATA_MB)
    p.add_argument("--seuil-timeout-sec", type=int, default=SEUIL_TIMEOUT_SEC)
    p.add_argument("--starting-offsets", default="latest", help="latest = seulement les nouveaux appels")
    p.add_argument("--cores", default="2", help="coeurs Spark réservés au streaming en mode cluster (sur 4)")
    p.add_argument("--checkpoint-dir", default=CHECKPOINT_ROOT,
                   help="points de reprise ; file:///tmp/stream_alerts = disque local (bien plus rapide que HDFS)")
    return p.parse_args(argv)


def main(argv=None):
    args = parse_args(argv)
    sinks = {s.strip() for s in args.sinks.split(",") if s.strip()}

    spark = (SparkSession.builder.appName("job_stream_alerts").enableHiveSupport()
             .config("spark.sql.session.timeZone", "UTC")         # le simulateur date les appels en UTC
             .config("spark.cores.max", args.cores)               # par défaut 2 : laisse 2 coeurs aux jobs batch
             .config("spark.sql.shuffle.partitions", "4")         # petits micro-lots : peu de partitions = plus rapide
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")                       # masque les "falling behind" du démarrage
    if "hdfs" in sinks:
        spark.sql("CREATE DATABASE IF NOT EXISTS telecom")
        spark.sql(DDL)

    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
           .option("subscribe", TOPIC_IN)
           .option("startingOffsets", args.starting_offsets)
           .option("failOnDataLoss", "false")
           .load()
           .select(F.col("value").cast("string").alias("value")))
    events = parse_events(raw)

    # Chemin rapide : Kafka + terminal. Si Kafka est une destination, l'archivage HDFS est fait à part (ci-dessous).
    fast_sinks = sinks - {"hdfs"} if "kafka" in sinks else sinks
    emitter = make_emitter(fast_sinks)
    for name, df in build_rules(events, args).items():
        (df.writeStream.queryName(name)
         .outputMode(RULES[name][1])
         .foreachBatch(emitter)
         .option("checkpointLocation", f"{args.checkpoint_dir}/{name}")
         .trigger(processingTime=f"{args.trigger} seconds")
         .start())

    if "kafka" in sinks and "hdfs" in sinks:                 # chemin lent : relit network-alerts toutes les 30 s
        (spark.readStream.format("kafka")
         .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP).option("subscribe", TOPIC_OUT)
         .option("startingOffsets", "latest").option("failOnDataLoss", "false").load()
         .select(F.col("value").cast("string").alias("value"))
         .writeStream.queryName("archive").foreachBatch(archive_batch)
         .option("checkpointLocation", f"{args.checkpoint_dir}/archive")
         .trigger(processingTime=f"{ARCHIVE_TRIGGER_SEC} seconds").start())

    print(f">> Détection temps réel démarrée sur « {TOPIC_IN} » (micro-lot toutes les {args.trigger} s) "
          f"-> {', '.join(sorted(sinks))}. Ctrl+C pour arrêter.", flush=True)
    try:
        spark.streams.awaitAnyTermination()
    except KeyboardInterrupt:
        print(">> Arrêt demandé")
    finally:
        for q in spark.streams.active:
            q.stop()
        spark.stop()


if __name__ == "__main__":
    main()
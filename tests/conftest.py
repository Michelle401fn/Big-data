"""Fixtures communes : une session Spark locale (sans cluster, sans Hive) et un constructeur de CDR."""
import os
import sys
import tempfile
from datetime import datetime

import pytest

# Les jobs lisent TELECOMBDA_BASE à l'import : on le pointe vers un dossier local temporaire (pas de HDFS en test).
_TMP = tempfile.mkdtemp(prefix="telecombda_tests_")
os.environ["TELECOMBDA_BASE"] = f"file://{_TMP}/data"

# ISOLATION : dans le conteneur, SPARK_CONF_DIR pointe sur config/spark/ (vrai metastore Hive + HDFS). Les tests
# créent et écrasent des tables telecom.* : ils ne doivent JAMAIS toucher au vrai metastore ni à HDFS.
# Un dossier de configuration vide force donc Spark en local pur (Derby + système de fichiers local).
_EMPTY_CONF = os.path.join(_TMP, "spark-conf")
os.makedirs(_EMPTY_CONF, exist_ok=True)
os.environ["SPARK_CONF_DIR"] = _EMPTY_CONF
os.environ["HADOOP_CONF_DIR"] = _EMPTY_CONF

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)   # comme PYTHONPATH=/opt/telecombda dans les conteneurs
for sub in ("jobs", "simulator"):
    sys.path.insert(0, os.path.join(ROOT, sub))

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql.types import (DoubleType, IntegerType, StringType, StructField,  # noqa: E402
                               StructType, TimestampType)

CDR_SCHEMA = StructType([
    StructField("call_id", StringType()),
    StructField("caller_msisdn", StringType()),
    StructField("callee_msisdn", StringType()),
    StructField("call_start", TimestampType()),
    StructField("duration_sec", IntegerType()),
    StructField("cell_id", StringType()),
    StructField("call_type", StringType()),
    StructField("status", StringType()),
    StructField("data_mb", DoubleType()),
])


@pytest.fixture(scope="session")
def spark():
    """Spark local AVEC Hive (métastore Derby temporaire) : permet de tester les main() des jobs."""
    s = (SparkSession.builder.master("local[2]").appName("telecombda-tests")
         .config("spark.sql.shuffle.partitions", "2")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.ui.enabled", "false")
         .config("spark.driver.bindAddress", "127.0.0.1")
         .config("spark.driver.host", "127.0.0.1")
         .config("spark.sql.warehouse.dir", f"{_TMP}/warehouse")
         .config("spark.hadoop.javax.jdo.option.ConnectionURL",
                 f"jdbc:derby:;databaseName={_TMP}/metastore;create=true")
         .enableHiveSupport()
         .getOrCreate())
    # Garde-fou : si la session n'est pas strictement locale et isolée, on arrête TOUT avant d'écrire quoi que ce soit.
    hconf = s.sparkContext._jsc.hadoopConfiguration()
    problemes = []
    if not s.sparkContext.master.startswith("local"):
        problemes.append(f"master={s.sparkContext.master}")
    if (hconf.get("hive.metastore.uris") or "").strip():
        problemes.append(f"metastore={hconf.get('hive.metastore.uris')}")
    if not (hconf.get("fs.defaultFS") or "").startswith("file:"):
        problemes.append(f"fs.defaultFS={hconf.get('fs.defaultFS')}")
    if _TMP not in s.conf.get("spark.sql.warehouse.dir"):
        problemes.append("warehouse hors du dossier temporaire")
    if problemes:
        s.stop()
        pytest.exit("Tests arrêtés : la session Spark n'est pas isolée du cluster (" + ", ".join(problemes) + ")",
                    returncode=3)
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()


@pytest.fixture
def keep_spark_alive(monkeypatch):
    """Les main() des jobs appellent spark.stop() en fin de run : on la neutralise pour garder la session partagée."""
    monkeypatch.setattr(SparkSession, "stop", lambda self: None)


@pytest.fixture
def make_cdr(spark):
    """make_cdr([dict, ...]) -> DataFrame au schéma de telecom.cdr_raw (valeurs par défaut = appel VOICE réussi)."""
    counter = {"n": 0}

    def _make(rows):
        out = []
        for r in rows:
            counter["n"] += 1
            d = {"call_id": f"id{counter['n']}", "caller_msisdn": "0600000001",
                 "callee_msisdn": "0600000002", "call_start": "2026-11-20 10:00:00",
                 "duration_sec": 60, "cell_id": "CELL_MEK_001", "call_type": "VOICE",
                 "status": "SUCCESS", "data_mb": 0.0}
            d.update(r)
            ts = d["call_start"]
            if isinstance(ts, str):
                ts = datetime.strptime(ts, "%Y-%m-%d %H:%M:%S")
            out.append((d["call_id"], d["caller_msisdn"], d["callee_msisdn"], ts, d["duration_sec"],
                        d["cell_id"], d["call_type"], d["status"], d["data_mb"]))
        return spark.createDataFrame(out, CDR_SCHEMA)

    return _make


@pytest.fixture(scope="session")
def cdr_table(spark):
    """Crée telecom.cdr_raw (via setup_cdr_raw, comme en production) sur un petit jeu de CDR de 2 semaines."""
    import setup_cdr_raw
    from pyspark.sql import functions as F

    base = os.environ["TELECOMBDA_BASE"]
    rows = []
    n = 0
    for jour in ("2026-11-16", "2026-11-17", "2026-11-18", "2026-11-20", "2026-11-22"):
        for k in range(12):
            n += 1
            kind = ("VOICE", "DATA", "SMS")[k % 3]
            rows.append((f"id{n}", f"060000000{k % 4}", "0700000000", datetime.strptime(f"{jour} 1{k % 8}:0{k % 6}:00",
                         "%Y-%m-%d %H:%M:%S"), 0 if kind == "SMS" else 30 + k, f"CELL_MEK_00{1 + k % 2}", kind,
                         ("SUCCESS", "SUCCESS", "FAILED", "DROPPED")[k % 4], 5.0 * k if kind == "DATA" else 0.0))
    df = (spark.createDataFrame(rows, CDR_SCHEMA).withColumn("ingested_at", F.current_timestamp())
          .withColumn("year", F.date_format("call_start", "yyyy")).withColumn("month", F.date_format("call_start", "MM"))
          .withColumn("day", F.date_format("call_start", "dd")))
    df.write.mode("overwrite").partitionBy("year", "month", "day").parquet(f"{base}/raw/cdr")
    from unittest import mock
    with mock.patch.object(SparkSession, "stop", lambda self: None):
        setup_cdr_raw.main()
    return spark.table("telecom.cdr_raw")

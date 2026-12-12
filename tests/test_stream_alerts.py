"""Tests de job_stream_alerts : les 4 règles (sur DataFrames classiques) + un vrai flux Structured Streaming."""
import json
import os
from datetime import datetime, timedelta

from pyspark.sql import functions as F

import job_stream_alerts as jsa


def _events(make_cdr, rows):
    """CDR de test -> format attendu par les règles (call_ts + zone), comme parse_events en sortie."""
    return (make_cdr(rows).withColumnRenamed("call_start", "call_ts")
            .withColumn("zone", F.split("cell_id", "_").getItem(1)))


def _burst(n, cell="CELL_MEK_001", start="2026-11-20 10:00:00", **extra):
    t0 = datetime.strptime(start, "%Y-%m-%d %H:%M:%S")
    return [dict(cell_id=cell, call_start=(t0 + timedelta(milliseconds=50 * i)).strftime("%Y-%m-%d %H:%M:%S"),
                 **extra) for i in range(n)]


def test_parse_events_garde_seulement_les_appels_valides(spark):
    ok = {"call_id": "a", "caller_msisdn": "0611111111", "callee_msisdn": "0622222222",
          "call_start": "2026-11-20 10:00:00", "duration_sec": 30, "cell_id": "CELL_CAS_004",
          "call_type": "VOICE", "status": "SUCCESS", "data_mb": 0.0}
    bad = dict(ok, call_id="b", caller_msisdn="0511111111")           # format MSISDN invalide
    raw = spark.createDataFrame([(json.dumps(ok),), (json.dumps(bad),), ("pas du json",)], ["value"])
    rows = jsa.parse_events(raw).collect()
    assert [r.call_id for r in rows] == ["a"]
    assert rows[0].zone == "CAS"


def test_surcharge_detectee_au_dessus_de_500_appels_par_minute(make_cdr):
    alerts = jsa.detect_overload(_events(make_cdr, _burst(600))).collect()
    assert len(alerts) == 1
    a = alerts[0]
    assert (a.alert_type, a.severity, a.entity_id, a.zone) == ("CELL_OVERLOAD", "CRITIQUE", "CELL_MEK_001", "MEK")
    assert a.metric_value == 600 and a.threshold == 500


def test_pas_de_surcharge_sous_le_seuil(make_cdr):
    assert jsa.detect_overload(_events(make_cdr, _burst(400))).count() == 0


def test_taux_echec_superieur_a_15_pct(make_cdr):
    rows = _burst(90, status="SUCCESS") + _burst(30, status="FAILED", start="2026-11-20 10:00:30")
    alerts = jsa.detect_failure_rate(_events(make_cdr, rows)).collect()
    assert alerts, "25 % d'échecs doit déclencher une alerte"
    assert {a.metric_value for a in alerts} == {25.0}
    assert all(a.alert_type == "HIGH_FAILURE_RATE" for a in alerts)


def test_taux_echec_ignore_si_trop_peu_d_appels(make_cdr):
    """Moins de 100 appels : le taux n'est pas significatif (c'était la source des fausses alertes)."""
    rows = _burst(28, status="SUCCESS") + _burst(12, status="FAILED", start="2026-11-20 10:00:30")   # 30 %, 40 appels
    assert jsa.detect_failure_rate(_events(make_cdr, rows)).count() == 0


def test_pic_data_par_zone(make_cdr):
    rows = _burst(10, cell="CELL_RAB_002", call_type="DATA", data_mb=200.0)   # 2 000 MB sur la zone RAB
    alerts = jsa.detect_data_peak(_events(make_cdr, rows), seuil_mb=1500).collect()
    assert alerts and all(a.entity_id == "RAB" and a.metric_value == 2000.0 for a in alerts)
    assert jsa.detect_data_peak(_events(make_cdr, rows), seuil_mb=5000).count() == 0


def test_appel_anormalement_long(make_cdr):
    rows = [dict(duration_sec=4000), dict(duration_sec=120), dict(call_type="DATA", duration_sec=9000)]
    alerts = jsa.detect_timeouts(_events(make_cdr, rows)).collect()
    assert len(alerts) == 1 and alerts[0].metric_value == 4000


def test_emetteur_anti_repetition_par_entite(make_cdr, tmp_path):
    """Deux fenêtres différentes, même cellule : la 2e alerte attend la fin du délai (COOLDOWN_SEC)."""
    clock = {"t": 1000.0}
    emit = jsa.make_emitter({"hdfs"}, alerts_path=f"file://{tmp_path}/alerts", clock=lambda: clock["t"])
    minute1 = jsa.detect_overload(_events(make_cdr, _burst(600, start="2026-11-20 10:00:00")))
    minute2 = jsa.detect_overload(_events(make_cdr, _burst(600, start="2026-11-20 10:01:00")))
    emit(minute1, 0)
    clock["t"] += 10                                                    # 10 s plus tard : encore dans le délai
    emit(minute2, 1)
    read = lambda: minute1.sparkSession.read.parquet(f"file://{tmp_path}/alerts").count()  # noqa: E731
    assert read() == 1
    clock["t"] += 60                                                    # délai écoulé : la 2e minute est publiée
    emit(minute2, 2)
    assert read() == 2


def test_archivage_depuis_le_topic_network_alerts(spark, make_cdr, tmp_path):
    alerts = jsa.add_detection_info(jsa.detect_overload(_events(make_cdr, _burst(600))))
    messages = alerts.select(F.to_json(F.struct(*alerts.columns)).alias("value"))
    messages = messages.unionByName(spark.createDataFrame([("pas du json",)], ["value"]))
    jsa.archive_batch(messages, 0, alerts_path=f"file://{tmp_path}/archive")
    out = spark.read.parquet(f"file://{tmp_path}/archive")
    assert out.count() == 1 and out.first().alert_type == "CELL_OVERLOAD"


def test_emetteur_ne_publie_chaque_alerte_qu_une_fois(make_cdr, tmp_path):
    alerts = jsa.detect_overload(_events(make_cdr, _burst(600)))
    emit = jsa.make_emitter({"hdfs"}, alerts_path=f"file://{tmp_path}/alerts")
    emit(alerts, 0)
    emit(alerts, 1)                                                     # même anomalie au micro-lot suivant
    out = alerts.sparkSession.read.parquet(f"file://{tmp_path}/alerts")
    assert out.count() == 1
    r = out.first()
    assert r.latency_sec is not None and r.detected_at is not None and r.alert_date


def test_vrai_flux_structured_streaming(spark, tmp_path):
    """Bout en bout en mode FLUX : fichiers JSON (à la place de Kafka) -> parse -> 4 règles -> alertes archivées."""
    src = tmp_path / "in"
    src.mkdir()
    t0 = datetime(2026, 11, 20, 10, 0, 0)
    lines = []
    for i in range(700):                                                # 700 appels en 1 min sur une cellule, 30 % FAILED
        lines.append({"call_id": f"c{i}", "caller_msisdn": "0611111111", "callee_msisdn": "0622222222",
                      "call_start": (t0 + timedelta(milliseconds=80 * i)).strftime("%Y-%m-%d %H:%M:%S"),
                      "duration_sec": 0 if i % 10 < 3 else 60, "cell_id": "CELL_FES_010", "call_type": "VOICE",
                      "status": "FAILED" if i % 10 < 3 else "SUCCESS", "data_mb": 0.0})
    lines.append(dict(lines[0], call_id="long", duration_sec=5000, status="SUCCESS"))
    (src / "part-0.json").write_text("\n".join(json.dumps(x) for x in lines), encoding="utf-8")

    args = jsa.parse_args([])
    events = jsa.parse_events(spark.readStream.text(str(src)))
    emit = jsa.make_emitter({"hdfs"}, alerts_path=f"file://{tmp_path}/alerts")
    for name, df in jsa.build_rules(events, args).items():
        q = (df.writeStream.outputMode(jsa.RULES[name][1]).foreachBatch(emit)
             .option("checkpointLocation", str(tmp_path / "chk" / name)).trigger(availableNow=True).start())
        q.awaitTermination()

    out = spark.read.parquet(f"file://{tmp_path}/alerts")
    types = {r.alert_type for r in out.select("alert_type").distinct().collect()}
    assert types == {"CELL_OVERLOAD", "HIGH_FAILURE_RATE", "CALL_TIMEOUT"}
    assert out.filter("alert_type = 'CELL_OVERLOAD'").count() == 1
    assert os.path.isdir(tmp_path / "chk" / "overload")
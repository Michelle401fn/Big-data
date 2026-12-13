"""job_dashboard_marts : zone principale, revenus par zone, regroupement des alertes en incidents (MTTR)."""
import sys
from datetime import datetime, timedelta

import pytest

import job_dashboard_marts as dm
from job_stream_alerts import ALERT_COLUMNS

T0 = datetime(2026, 12, 13, 10, 0, 0)


def _alert(spark_rows, typ, entity, start_min, length_min=1, aid=None, zone="RAB", metric=600.0):
    s = T0 + timedelta(minutes=start_min)
    e = s + timedelta(minutes=length_min)
    spark_rows.append((aid or f"{typ}-{entity}-{start_min}", typ, "CRITIQUE", "CELL", entity, zone, s, e, metric,
                       500.0, "msg", e))


def _alerts_df(spark, rows):
    return spark.createDataFrame(rows, ALERT_COLUMNS)


def test_zone_principale(spark, make_cdr):
    cdr = make_cdr([{"caller_msisdn": "0600000001", "cell_id": "CELL_RAB_001"}] * 3
                   + [{"caller_msisdn": "0600000001", "cell_id": "CELL_CAS_002"}]
                   + [{"caller_msisdn": "0600000002", "cell_id": "CELL_FES_001"},
                      {"caller_msisdn": "0600000002", "cell_id": "CELL_AGA_001"}])     # égalité -> AGA (alphabétique)
    rows = {r.caller_msisdn: r for r in dm.home_zone(cdr, dm.zones_df(spark)).collect()}
    assert rows["0600000001"].zone == "RAB" and rows["0600000001"].ville == "Rabat"
    assert rows["0600000001"].nb_appels_total == 4 and rows["0600000001"].part_zone_pct == 75.0
    assert rows["0600000002"].zone == "AGA"


def test_revenus_par_zone(spark):
    home = spark.createDataFrame([("a", "RAB", "Rabat"), ("b", "RAB", "Rabat"), ("c", "CAS", "Casablanca")],
                                 ["caller_msisdn", "zone", "ville"])
    profile = spark.createDataFrame([("a", "Month-to-month", 100.0, 1), ("b", "Month-to-month", 50.0, 0),
                                     ("c", "Two year", 30.0, 0)],
                                    ["caller_msisdn", "contract", "monthly_charges", "churn_label"])
    out = {(r.zone, r.contract): r for r in dm.revenue_by_zone(home, profile).collect()}
    rab = out[("RAB", "Month-to-month")]
    assert rab.nb_clients == 2 and rab.revenu_mensuel_total == 150.0 and rab.revenu_mensuel_moyen == 75.0
    assert rab.nb_churn == 1 and rab.taux_churn_pct == 50.0 and rab.revenu_perdu_churn == 100.0
    assert out[("CAS", "Two year")].revenu_perdu_churn == 0.0


def test_incidents_regroupement_et_duree(spark):
    rows = []
    for m in (0, 1, 2):                                   # 3 minutes consécutives -> 1 incident de 3 min
        _alert(rows, "CELL_OVERLOAD", "CELL_RAB_001", m)
    _alert(rows, "CELL_OVERLOAD", "CELL_RAB_001", 10)     # 7 min plus tard -> nouvel incident
    _alert(rows, "CELL_OVERLOAD", "CELL_CAS_001", 0, zone="CAS")
    for m in (0, 1):                                      # fenêtres glissantes de 5 min qui se chevauchent
        _alert(rows, "HIGH_FAILURE_RATE", "CELL_RAB_001", m, length_min=5, metric=25.0)
    _alert(rows, "CALL_TIMEOUT", "appel-1", 0, length_min=0)          # pas une panne réseau : exclu
    inc = dm.build_incidents(_alerts_df(spark, rows), gap_sec=120, now=T0 + timedelta(hours=1)).collect()

    par = {(r.alert_type, r.entity_id, r.debut): r for r in inc}
    assert len(inc) == 4 and not any(r.alert_type == "CALL_TIMEOUT" for r in inc)
    long_ = par[("CELL_OVERLOAD", "CELL_RAB_001", T0)]
    assert long_.duree_sec == 180.0 and long_.nb_alertes == 3 and long_.statut == "RESOLU"
    assert par[("CELL_OVERLOAD", "CELL_RAB_001", T0 + timedelta(minutes=10))].duree_sec == 60.0
    fr = par[("HIGH_FAILURE_RATE", "CELL_RAB_001", T0)]
    assert fr.duree_sec == 360.0 and fr.metric_max == 25.0 and fr.incident_date == "2026-12-13"
    assert len({r.incident_id for r in inc}) == 4


def test_incident_en_cours(spark):
    rows = []
    _alert(rows, "DATA_PEAK", "RAB", 0, length_min=60)
    inc = dm.build_incidents(_alerts_df(spark, rows), now=T0 + timedelta(minutes=61)).first()
    assert inc.statut == "EN_COURS" and inc.duree_sec == 3600.0


def test_doublon_d_alerte_compte_une_fois(spark):
    rows = []
    _alert(rows, "CELL_OVERLOAD", "CELL_RAB_001", 0, aid="meme-id")
    _alert(rows, "CELL_OVERLOAD", "CELL_RAB_001", 0, aid="meme-id")
    assert dm.build_incidents(_alerts_df(spark, rows), now=T0).first().nb_alertes == 1


def test_main_de_bout_en_bout(spark, cdr_table, keep_spark_alive, monkeypatch):
    import job_stream_alerts as sa
    spark.sql(sa.DDL)
    rows = []
    for m in (0, 1):
        _alert(rows, "CELL_OVERLOAD", "CELL_RAB_001", m)
    alerts = _alerts_df(spark, rows)
    sa.add_detection_info(alerts).withColumn("alert_date", dm.F.lit("2026-12-13")) \
        .write.insertInto("telecom.realtime_alerts", overwrite=True)
    profile_rows = [(f"060000000{k}", "Month-to-month", 50.0 + k, k % 2) for k in range(4)]
    spark.createDataFrame(profile_rows, ["caller_msisdn", "contract", "monthly_charges", "churn_label"]) \
        .createOrReplaceTempView("profil_test")
    monkeypatch.setattr(spark.catalog, "tableExists",
                        lambda name, *a: name in ("telecom.client_profile", "telecom.realtime_alerts"))
    real_table = spark.table
    monkeypatch.setattr(spark, "table",
                        lambda name: real_table("profil_test") if name == "telecom.client_profile" else real_table(name))
    monkeypatch.setattr(sys, "argv", ["job_dashboard_marts.py"])
    dm.main()
    assert spark.sql("SELECT COUNT(*) FROM telecom.client_home_zone").first()[0] == 4
    assert spark.sql("SELECT SUM(nb_clients) FROM telecom.revenue_by_zone").first()[0] == 4
    r = spark.sql("SELECT COUNT(*) n, MAX(duree_sec) d FROM telecom.network_incidents").first()
    assert r.n == 1 and r.d == 120.0


def test_args(monkeypatch):
    monkeypatch.setattr(sys, "argv", ["x", "--gap-sec", "300"])
    assert dm.parse_args().gap_sec == 300
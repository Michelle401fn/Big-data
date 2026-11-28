"""job_daily_kpi : KPIs par jour et par zone, volume horaire, lecture des arguments."""
import sys

import pytest

import job_daily_kpi as kpi


@pytest.fixture
def zones(spark):
    return spark.createDataFrame(kpi.ZONES, ["zone", "ville"])


def test_kpis_journaliers(spark, make_cdr, zones):
    cdr = make_cdr([
        {"status": "SUCCESS", "duration_sec": 100},
        {"status": "SUCCESS", "duration_sec": 200},
        {"status": "DROPPED", "duration_sec": 30},
        {"status": "FAILED", "duration_sec": 0},
        {"call_type": "DATA", "data_mb": 12.5, "cell_id": "CELL_MEK_002"},
        {"call_type": "SMS", "duration_sec": 0},
        {"cell_id": "CELL_CAS_001"},
    ])
    daily, _ = kpi.compute_kpis(cdr, zones)
    rows = {r.zone: r for r in daily.collect()}
    mek = rows["MEK"]
    assert (mek.nb_appels, mek.nb_voice, mek.nb_data, mek.nb_sms) == (6, 4, 1, 1)
    assert (mek.nb_success, mek.nb_failed, mek.nb_dropped) == (4, 1, 1)
    assert mek.taux_echec_pct == pytest.approx(16.67)          # 1 / 6
    assert mek.taux_coupure_pct == pytest.approx(20.0)         # 1 / (4 SUCCESS + 1 DROPPED)
    assert mek.duree_moy_voice_sec == pytest.approx(110.0)     # (100+200+30)/3 ; FAILED (durée 0) exclu
    assert mek.data_total_mb == pytest.approx(12.5)
    assert mek.nb_cellules_actives == 2
    assert mek.ville == "Meknès" and mek.kpi_date == "2026-11-20"
    assert rows["CAS"].ville == "Casablanca"


def test_colonne_de_partition_en_dernier(spark, make_cdr, zones):
    daily, hourly = kpi.compute_kpis(make_cdr([{}]), zones)
    assert daily.columns[-1] == "kpi_date" and hourly.columns[-1] == "kpi_date"


def test_volume_horaire(spark, make_cdr, zones):
    cdr = make_cdr([{"call_start": "2026-11-20 09:05:00"}, {"call_start": "2026-11-20 09:55:00"},
                    {"call_start": "2026-11-20 14:00:00", "call_type": "SMS"}])
    _, hourly = kpi.compute_kpis(cdr, zones)
    got = {(r.heure, r.zone, r.call_type): r.nb_appels for r in hourly.collect()}
    assert got == {(9, "MEK", "VOICE"): 2, (14, "MEK", "SMS"): 1}


def test_taux_coupure_nul_si_aucun_appel_etabli(spark, make_cdr, zones):
    daily, _ = kpi.compute_kpis(make_cdr([{"status": "FAILED", "duration_sec": 0}]), zones)
    assert daily.first().taux_coupure_pct is None   # division par 0 -> NULL (Spark), pas d'erreur


def test_args_date_unique(monkeypatch):
    monkeypatch.setattr(sys, "argv", ["x", "--date", "2026-11-20"])
    a = kpi.parse_args()
    assert a.start_date == a.end_date == "2026-11-20"


def test_args_plage_et_defaut_veille(monkeypatch):
    monkeypatch.setattr(sys, "argv", ["x", "--start-date", "2026-10-01"])
    a = kpi.parse_args()
    assert a.start_date == a.end_date == "2026-10-01"
    monkeypatch.setattr(sys, "argv", ["x"])
    a = kpi.parse_args()
    assert a.start_date == a.end_date and len(a.start_date) == 10


def test_args_all(monkeypatch):
    monkeypatch.setattr(sys, "argv", ["x", "--all"])
    assert kpi.parse_args().all is True

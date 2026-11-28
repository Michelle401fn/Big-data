"""job_cell_analysis : charge, pointes par minute, heure de pointe, statut ANOMALIE."""
import sys

import pytest

import job_cell_analysis as ca


def _by_cell(df):
    return {r.cell_id: r for r in df.collect()}


def test_metriques_de_base(spark, make_cdr):
    cdr = make_cdr(
        [{"cell_id": "CELL_MEK_001", "call_start": "2026-11-20 10:00:00", "status": "SUCCESS"}] * 3
        + [{"cell_id": "CELL_MEK_001", "call_start": "2026-11-20 10:30:00", "status": "DROPPED"}]
        + [{"cell_id": "CELL_MEK_002", "call_start": "2026-11-20 15:00:00"}] * 2)
    r = _by_cell(ca.compute_cell_performance(cdr))
    c1, c2 = r["CELL_MEK_001"], r["CELL_MEK_002"]
    assert (c1.nb_appels, c1.nb_dropped, c1.nb_failed) == (4, 1, 0)
    assert c1.taux_coupure_pct == pytest.approx(25.0)
    assert c1.zone == "MEK" and c1.heure_pointe == 10 and c2.heure_pointe == 15
    assert c1.pic_appels_minute == 3                   # 3 appels dans la même minute 10:00
    assert c1.indice_charge == pytest.approx(1.33)     # 4 / moyenne(4, 2) = 4 / 3
    assert (c1.rang_charge, c2.rang_charge) == (1, 2)
    assert c1.statut == "NORMAL" and c2.statut == "NORMAL"


def test_surcharge_par_minute_donne_anomalie(spark, make_cdr):
    rows = [{"cell_id": "CELL_TNG_001", "call_start": "2026-11-20 12:00:10"}] * 501
    rows += [{"cell_id": "CELL_TNG_002"}]
    r = _by_cell(ca.compute_cell_performance(make_cdr(rows)))
    assert r["CELL_TNG_001"].pic_appels_minute == 501
    assert r["CELL_TNG_001"].minutes_surcharge == 1
    assert r["CELL_TNG_001"].statut == "ANOMALIE"
    assert r["CELL_TNG_002"].statut == "NORMAL"


def test_seuil_surcharge_strict(spark, make_cdr):
    rows = [{"cell_id": "CELL_TNG_001", "call_start": "2026-11-20 12:00:10"}] * 500
    r = _by_cell(ca.compute_cell_performance(make_cdr(rows)))
    assert r["CELL_TNG_001"].minutes_surcharge == 0      # 500 pile n'est pas "au-dessus de 500"


def test_taux_echec_eleve_donne_anomalie(spark, make_cdr):
    rows = ([{"cell_id": "CELL_FES_001", "status": "FAILED", "duration_sec": 0}] * 10
            + [{"cell_id": "CELL_FES_001"}] * 30)        # 40 appels, 25 % d'échecs
    r = _by_cell(ca.compute_cell_performance(make_cdr(rows)))
    assert r["CELL_FES_001"].taux_echec_pct == pytest.approx(25.0)
    assert r["CELL_FES_001"].statut == "ANOMALIE"


def test_trop_peu_d_appels_pour_juger_un_taux(spark, make_cdr):
    rows = [{"cell_id": "CELL_FES_002", "status": "FAILED", "duration_sec": 0}] * 5   # 100 % d'échecs, 5 appels
    r = _by_cell(ca.compute_cell_performance(make_cdr(rows)))
    assert r["CELL_FES_002"].statut == "NORMAL"


def test_variante_avec_cache_identique(spark, make_cdr):
    cdr = make_cdr([{"cell_id": "CELL_RAB_001"}, {"cell_id": "CELL_RAB_002", "status": "FAILED"}])
    a = sorted(ca.compute_cell_performance(cdr).collect())
    b = sorted(ca.compute_cell_performance(cdr, use_cache=True).collect())
    assert a == b


def test_jours_independants_et_partition_en_dernier(spark, make_cdr):
    cdr = make_cdr([{"call_start": "2026-11-20 10:00:00"}, {"call_start": "2026-11-21 10:00:00"}])
    df = ca.compute_cell_performance(cdr)
    assert df.columns[-1] == "kpi_date"
    assert {r.kpi_date for r in df.collect()} == {"2026-11-20", "2026-11-21"}


def test_args(monkeypatch):
    monkeypatch.setattr(sys, "argv", ["x", "--date", "2026-11-20", "--cache"])
    a = ca.parse_args()
    assert a.start_date == a.end_date == "2026-11-20" and a.cache is True
    monkeypatch.setattr(sys, "argv", ["x", "--all"])
    assert ca.parse_args().all is True
    monkeypatch.setattr(sys, "argv", ["x"])
    a = ca.parse_args()
    assert a.start_date == a.end_date

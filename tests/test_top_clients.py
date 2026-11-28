"""job_top_clients : classement hebdomadaire VOICE (minutes) et DATA (Mo)."""
import sys
from datetime import date

import job_top_clients as tc


def test_monday_of():
    assert tc.monday_of(date(2026, 11, 18)) == date(2026, 11, 16)   # mercredi -> lundi
    assert tc.monday_of(date(2026, 11, 16)) == date(2026, 11, 16)   # lundi -> lui-même
    assert tc.monday_of(date(2026, 11, 22)) == date(2026, 11, 16)   # dimanche -> lundi précédent


def _rows(df):
    return {(r.type_usage, r.rang): r for r in df.collect()}


def test_classement_voice_en_minutes(spark, make_cdr):
    cdr = make_cdr([
        {"caller_msisdn": "0600000001", "duration_sec": 600},
        {"caller_msisdn": "0600000001", "duration_sec": 600, "call_start": "2026-11-21 10:00:00"},
        {"caller_msisdn": "0600000002", "duration_sec": 900},
        {"caller_msisdn": "0600000003", "duration_sec": 0, "status": "FAILED"},   # durée 0 -> exclu
    ])
    r = _rows(tc.compute_top_clients(cdr))
    assert r[("VOICE", 1)].caller_msisdn == "0600000001"
    assert r[("VOICE", 1)].valeur == 20.0 and r[("VOICE", 1)].unite == "minutes"
    assert r[("VOICE", 1)].nb_appels == 2 and r[("VOICE", 1)].nb_jours_actifs == 2
    assert r[("VOICE", 2)].valeur == 15.0
    assert ("VOICE", 3) not in r


def test_classement_data_en_mo(spark, make_cdr):
    cdr = make_cdr([
        {"caller_msisdn": "0600000001", "call_type": "DATA", "data_mb": 40.0},
        {"caller_msisdn": "0600000002", "call_type": "DATA", "data_mb": 100.0},
        {"caller_msisdn": "0600000003", "call_type": "DATA", "data_mb": 0.0},     # 0 Mo -> exclu
        {"caller_msisdn": "0600000004", "call_type": "SMS", "duration_sec": 0},   # SMS ignoré
    ])
    r = {k: v for k, v in _rows(tc.compute_top_clients(cdr)).items() if k[0] == "DATA"}
    assert [r[("DATA", i)].caller_msisdn for i in (1, 2)] == ["0600000002", "0600000001"]
    assert r[("DATA", 1)].unite == "Mo" and len(r) == 2


def test_limite_top_n_et_departage_par_numero(spark, make_cdr):
    cdr = make_cdr([{"caller_msisdn": f"06000000{i:02d}", "duration_sec": 60} for i in range(10)])
    out = tc.compute_top_clients(cdr, top_n=3).orderBy("rang").collect()
    assert [r.caller_msisdn for r in out] == ["0600000000", "0600000001", "0600000002"]  # égalité -> ordre du numéro


def test_semaines_separees_lundi_a_dimanche(spark, make_cdr):
    cdr = make_cdr([{"call_start": "2026-11-15 23:59:00"},    # dimanche -> semaine du 09/11
                    {"call_start": "2026-11-16 00:00:00"}])   # lundi    -> semaine du 16/11
    df = tc.compute_top_clients(cdr)
    assert df.columns[-1] == "week_start"
    assert {r.week_start for r in df.collect()} == {"2026-11-09", "2026-11-16"}


def test_args_semaine(monkeypatch):
    monkeypatch.setattr(sys, "argv", ["x", "--date", "2026-11-18"])
    a = tc.parse_args()
    assert str(a.week_start) == "2026-11-16" and str(a.week_end) == "2026-11-22"
    monkeypatch.setattr(sys, "argv", ["x"])
    a = tc.parse_args()
    assert a.week_start.weekday() == 0 and (a.week_end - a.week_start).days == 6
    monkeypatch.setattr(sys, "argv", ["x", "--all"])
    assert tc.parse_args().all is True

"""job_churn_scoring : features sur 30 jours, score à règles, niveaux de risque."""
import sys

import pytest
from pyspark.sql import functions as F

import job_churn_scoring as ch

AS_OF = "2026-11-22"


def _feat(df):
    return {r.caller_msisdn: r for r in df.collect()}


def test_fenetre_de_30_jours(spark, make_cdr):
    cdr = make_cdr([
        {"caller_msisdn": "0600000001", "call_start": "2026-11-22 10:00:00"},   # age 0   -> dedans
        {"caller_msisdn": "0600000002", "call_start": "2026-10-24 10:00:00"},   # age 29  -> dedans
        {"caller_msisdn": "0600000003", "call_start": "2026-10-23 10:00:00"},   # age 30  -> dehors
        {"caller_msisdn": "0600000004", "call_start": "2026-11-23 10:00:00"},   # futur   -> dehors
    ])
    assert set(_feat(ch.build_features(cdr, AS_OF))) == {"0600000001", "0600000002"}


def test_features_client(spark, make_cdr):
    cdr = make_cdr([
        {"call_start": "2026-11-22 10:00:00", "duration_sec": 100},
        {"call_start": "2026-11-21 10:00:00", "duration_sec": 200, "status": "DROPPED"},
        {"call_start": "2026-11-10 10:00:00", "duration_sec": 0, "status": "FAILED"},
        {"call_start": "2026-11-05 10:00:00", "call_type": "DATA", "data_mb": 30.0, "duration_sec": 50},
    ])
    f = _feat(ch.build_features(cdr, AS_OF))["0600000001"]
    assert f.nb_appels == 4 and f.nb_jours_actifs == 4
    assert f.duree_moy_voice_sec == pytest.approx(150.0)        # 100 et 200 (le FAILED de durée 0 est exclu)
    assert f.data_total_mb == pytest.approx(30.0)
    assert f.taux_echec_pct == pytest.approx(25.0)
    assert f.taux_coupure_pct == pytest.approx(33.33)           # 1 DROPPED / (2 SUCCESS + 1 DROPPED)
    assert f.jours_depuis_dernier_appel == 0


def test_ratio_activite_recente(spark, make_cdr):
    # 2 appels dans les 7 derniers jours, 23 appels avant : attendu 7j = 23/23*7 = 7 -> ratio 2/7
    rows = [{"call_start": "2026-11-22 10:00:00"}] * 2 + [{"call_start": "2026-11-05 10:00:00"}] * 23
    f = _feat(ch.build_features(make_cdr(rows), AS_OF))["0600000001"]
    assert f.ratio_activite_recente == pytest.approx(0.29, abs=0.01)


def test_ratio_stable_si_aucune_activite_ancienne(spark, make_cdr):
    f = _feat(ch.build_features(make_cdr([{"call_start": "2026-11-22 10:00:00"}]), AS_OF))["0600000001"]
    assert f.ratio_activite_recente == 1.0


def test_taux_coupure_zero_sans_appel_etabli(spark, make_cdr):
    cdr = make_cdr([{"status": "FAILED", "duration_sec": 0}])
    f = _feat(ch.build_features(cdr, AS_OF))["0600000001"]
    assert f.taux_coupure_pct == 0.0 and f.duree_moy_voice_sec == 0.0


def test_score_a_regles_bornes(spark):
    cols = ch.FEATURE_COLUMNS
    base = dict(nb_appels=10, nb_jours_actifs=5, duree_moy_voice_sec=60.0, data_total_mb=0.0,
                taux_echec_pct=0.0, taux_coupure_pct=0.0)
    data = [
        ("actif", dict(base, jours_depuis_dernier_appel=0, ratio_activite_recente=1.0)),
        ("silencieux", dict(base, jours_depuis_dernier_appel=29, ratio_activite_recente=0.0)),
        ("mi", dict(base, jours_depuis_dernier_appel=0, ratio_activite_recente=0.5)),
        ("boom", dict(base, jours_depuis_dernier_appel=0, ratio_activite_recente=3.0)),
    ]
    df = spark.createDataFrame([(k, *[v[c] for c in cols]) for k, v in data], ["caller_msisdn", *cols])
    scored, version = ch.rules_score(df)
    p = {r.caller_msisdn: r.churn_probability for r in scored.collect()}
    assert version == "rules-v0"
    assert p["actif"] == 0.0 and p["silencieux"] == 1.0
    assert p["mi"] == pytest.approx(0.25) and p["boom"] == 0.0      # une hausse d'activité ne donne pas de score négatif


def test_finalize_niveaux_de_risque(spark):
    df = spark.createDataFrame(
        [("a", 0.9), ("b", 0.7), ("c", 0.5), ("d", 0.4), ("e", 0.39)], ["caller_msisdn", "churn_probability"])
    for c in ("nb_appels", "nb_jours_actifs", "jours_depuis_dernier_appel"):
        df = df.withColumn(c, F.lit(1))
    df = df.withColumn("ratio_activite_recente", F.lit(1.0))
    out = ch.finalize(df, "rules-v0", AS_OF)
    assert out.columns[-1] == "score_date"
    lv = {r.caller_msisdn: r.risk_level for r in out.collect()}
    assert lv == {"a": "ELEVE", "b": "ELEVE", "c": "MOYEN", "d": "MOYEN", "e": "FAIBLE"}
    assert {r.model_version for r in out.collect()} == {"rules-v0"}


def test_score_sans_modele_utilise_les_regles(spark, make_cdr, tmp_path, monkeypatch):
    monkeypatch.setattr(ch, "MODEL_PATH", str(tmp_path / "pas_de_modele"))
    assert ch.model_exists(spark, ch.MODEL_PATH) is False
    feats = ch.build_features(make_cdr([{"call_start": "2026-11-22 10:00:00"}]), AS_OF)
    scored, version = ch.score(spark, feats)
    assert version == "rules-v0" and "churn_probability" in scored.columns


def test_model_exists_detecte_un_dossier(spark, tmp_path):
    (tmp_path / "m").mkdir()
    assert ch.model_exists(spark, str(tmp_path / "m")) is True


def test_args(monkeypatch):
    monkeypatch.setattr(sys, "argv", ["x", "--date", "2026-11-22"])
    assert ch.parse_args().date == "2026-11-22"
    monkeypatch.setattr(sys, "argv", ["x"])
    assert len(ch.parse_args().date) == 10

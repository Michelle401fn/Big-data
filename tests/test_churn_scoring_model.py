"""job_churn_scoring avec le VRAI modèle (Sprint 3) : jointure du profil, métadonnées, seuil, main() de bout en bout."""
import json
import sys
from datetime import datetime

import pytest
from pyspark.ml.classification import LogisticRegression
from pyspark.sql import functions as F

import churn_training as ct
import job_churn_scoring as ch
from conftest import CDR_SCHEMA

AS_OF = "2026-11-22"
PROFILE_COLS = ["caller_msisdn", "customer_id", *ct.CATEGORICAL, *ct.NUMERIC_PROFILE, "churn_label", "source"]


def _profile_row(msisdn, risky, i=0):
    """Client 'à risque' (mensuel, récent, fibre) ou 'fidèle' (2 ans, ancien, DSL)."""
    base = {c: "No" for c in ct.CATEGORICAL}
    base.update(gender="Female", phone_service="Yes", payment_method="Electronic check" if risky else "Credit card",
                internet_service="Fiber optic" if risky else "DSL",
                contract="Month-to-month" if risky else "Two year")
    tenure = 1 + i % 6 if risky else 50 + i % 20
    num = {"senior_citizen": 0, "tenure_months": tenure, "monthly_charges": 90.0 if risky else 40.0,
           "total_charges": 90.0 * tenure if risky else 40.0 * tenure}
    row = {"caller_msisdn": msisdn, "customer_id": f"C-{msisdn}", **base, **num,
           "churn_label": int(risky), "source": "test"}
    return tuple(row[c] for c in PROFILE_COLS)


def _cdr(spark, msisdns):
    rows = [(f"{m}-{k}", m, "0700000000", datetime(2026, 11, 22 - k, 10, 0), 60, "CELL_RAB_001", "VOICE",
             "SUCCESS", 0.0) for m in msisdns for k in range(3)]
    return spark.createDataFrame(rows, CDR_SCHEMA)


@pytest.fixture(scope="module")
def trained(spark, tmp_path_factory):
    """Un petit modèle entraîné avec le pipeline du notebook, sauvegardé avec ses métadonnées."""
    msisdns = [f"06{i:08d}" for i in range(120)]
    profile = spark.createDataFrame([_profile_row(m, i % 2 == 0, i) for i, m in enumerate(msisdns)], PROFILE_COLS)
    data = ct.build_training_set(profile, _cdr(spark, msisdns), AS_OF)
    model = ct.build_pipeline(LogisticRegression(featuresCol="features", labelCol=ct.LABEL, regParam=0.1)).fit(data)
    path = str(tmp_path_factory.mktemp("models") / "churn_model_v1")
    model.write().overwrite().save(path)
    meta = {"model_version": "churn_model_v1", "threshold": 0.36, "input_columns": ct.INPUT_COLUMNS}
    spark.createDataFrame([(json.dumps(meta),)], ["value"]).write.mode("overwrite").text(f"{path}_meta")
    return {"path": path, "profile": profile, "meta": meta}


def test_metadonnees_absentes_ou_presentes(spark, trained, tmp_path):
    assert ch.load_model_meta(spark, str(tmp_path / "rien")) is None
    meta = ch.load_model_meta(spark, trained["path"])
    assert meta["threshold"] == 0.36 and "contract" in meta["input_columns"]


def test_metadonnees_illisibles(spark, tmp_path):
    spark.createDataFrame([("pas du json",)], ["value"]).write.text(str(tmp_path / "m_meta"))
    assert ch.load_model_meta(spark, str(tmp_path / "m")) is None


def test_seuil_moyen():
    assert ch.medium_threshold({"threshold": 0.36}) == 0.36
    assert ch.medium_threshold(None) == ch.SEUIL_MOYEN
    assert ch.medium_threshold({"threshold": 0.9}) == ch.SEUIL_MOYEN    # au-dessus de ELEVE : ignoré
    assert ch.medium_threshold({"threshold": "x"}) == ch.SEUIL_MOYEN


def test_finalize_avec_seuil_du_modele(spark):
    df = spark.createDataFrame([("a", 0.35), ("b", 0.30)], ["caller_msisdn", "churn_probability"])
    for c in ("nb_appels", "nb_jours_actifs", "jours_depuis_dernier_appel"):
        df = df.withColumn(c, F.lit(1))
    df = df.withColumn("ratio_activite_recente", F.lit(1.0))
    lv = {r.caller_msisdn: r.risk_level for r in ch.finalize(df, "m", AS_OF, seuil_moyen=0.33).collect()}
    assert lv == {"a": "MOYEN", "b": "FAIBLE"}


def test_attach_profile(spark, trained):
    feats = ch.build_features(_cdr(spark, ["0600000000"]), AS_OF)
    assert ch.attach_profile(feats, None) is feats
    avec_meta = ch.attach_profile(feats, trained["profile"], trained["meta"])
    sans_meta = ch.attach_profile(feats, trained["profile"])
    assert "contract" in avec_meta.columns and "churn_label" not in avec_meta.columns
    assert "customer_id" not in sans_meta.columns and "contract" in sans_meta.columns


def test_score_avec_modele_et_profil(spark, trained, monkeypatch):
    monkeypatch.setattr(ch, "MODEL_PATH", trained["path"])
    clients = ["0600000000", "0600000001", "0699999999"]            # risqué, fidèle, sans profil
    feats = ch.build_features(_cdr(spark, clients), AS_OF)
    scored, version = ch.score(spark, feats, profile=trained["profile"], meta=trained["meta"])
    p = {r.caller_msisdn: r.churn_probability for r in scored.collect()}
    assert version == "churn_model_v1"
    assert set(p) == set(clients) and all(0.0 <= v <= 1.0 for v in p.values())
    assert p["0600000000"] > p["0600000001"]                         # le profil compte vraiment


def test_score_sans_table_profil(spark, trained, monkeypatch):
    monkeypatch.setattr(ch, "MODEL_PATH", trained["path"])
    monkeypatch.setattr(ch, "PROFILE_TABLE", "telecom.table_qui_n_existe_pas")
    feats = ch.build_features(_cdr(spark, ["0600000000"]), AS_OF)
    scored, version = ch.score(spark, feats)                          # pas de profil -> repli sur les règles
    assert version == "rules-v0" and scored.first().churn_probability is not None


def test_main_avec_modele(spark, cdr_table, keep_spark_alive, trained, monkeypatch):
    monkeypatch.setattr(ch, "MODEL_PATH", trained["path"])
    monkeypatch.setattr(ch, "load_profile", lambda s: trained["profile"])
    monkeypatch.setattr(sys, "argv", ["job_churn_scoring.py", "--date", "2026-11-21"])
    ch.main()
    r = spark.sql("SELECT COUNT(*) n, MIN(model_version) v, MIN(churn_probability) lo, MAX(churn_probability) hi "
                  "FROM telecom.churn_predictions WHERE score_date='2026-11-21'").first()
    assert r.n == 4 and r.v == "churn_model_v1" and 0.0 <= r.lo <= r.hi <= 1.0
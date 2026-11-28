"""job_client_profile : alignement client <-> numéro du simulateur, lecture Kaggle, profil synthétique."""
import random
import re
import sys
from datetime import datetime

import pytest

import cdr_simulator as sim
import job_client_profile as cp
from simulator.cdr_simulator import CUSTOMERS

KAGGLE_HEADER = ("customerID,gender,SeniorCitizen,Partner,Dependents,tenure,PhoneService,MultipleLines,"
                 "InternetService,OnlineSecurity,OnlineBackup,DeviceProtection,TechSupport,StreamingTV,"
                 "StreamingMovies,Contract,PaperlessBilling,PaymentMethod,MonthlyCharges,TotalCharges,Churn")


def kaggle_csv(path, ids, blank_total_for=None):
    lignes = [KAGGLE_HEADER]
    for i, cid in enumerate(ids):
        total = "" if cid == blank_total_for else f"{29.85 * (i + 1):.2f}"
        lignes.append(f"{cid},Female,0,Yes,No,{i},No,No phone service,DSL,No,Yes,No,No,No,No,Month-to-month,"
                      f"Yes,Electronic check,29.85,{total},{'Yes' if i % 2 else 'No'}")
    path.write_text("\n".join(lignes) + "\n")
    return f"file://{path}"


def test_synthetique_7043_clients_alignes_sur_le_simulateur(spark):
    out = cp.build_client_profile(cp.read_synthetic(spark, len(CUSTOMERS), 1), CUSTOMERS, "synthetic")
    assert out.count() == 7043
    assert out.select("caller_msisdn").distinct().count() == 7043
    numeros = {r.caller_msisdn for r in out.select("caller_msisdn").collect()}
    assert numeros == set(CUSTOMERS)                   # exactement les numéros qui appellent dans les CDR
    assert all(re.match(r"^0[67][0-9]{8}$", n) for n in numeros)
    assert out.columns[0] == "caller_msisdn" and out.columns[-1] == "source"


def test_synthetique_reproductible_et_plausible():
    a, b = cp.synthetic_rows(500, 5), cp.synthetic_rows(500, 5)
    assert a == b and a != cp.synthetic_rows(500, 6)
    taux = sum(r[-1] for r in cp.synthetic_rows(7043)) / 7043
    assert 0.20 < taux < 0.33                          # ordre de grandeur Kaggle (26,5 %)
    for r in cp.synthetic_rows(300):
        assert r[15] in ("Month-to-month", "One year", "Two year")
        if r[8] == "No":                                # pas d'internet -> pas d'options internet
            assert set(r[9:15]) == {"No internet service"}


def test_association_independante_de_l_ordre_du_fichier(spark):
    rows = cp.synthetic_rows(6, 1)
    msisdns = [f"06000000{i:02d}" for i in range(6)]
    a = cp.attach_msisdn(spark.createDataFrame(rows, cp.SYNTHETIC_SCHEMA), msisdns)
    b = cp.attach_msisdn(spark.createDataFrame(list(reversed(rows)), cp.SYNTHETIC_SCHEMA), msisdns)
    key = lambda df: sorted((r.customer_id, r.caller_msisdn) for r in df.collect())  # noqa: E731
    assert key(a) == key(b)
    assert dict(key(a))["SYN-00000"] == "0600000000"   # plus petit customer_id -> plus petit numéro


def test_effectif_different_refuse(spark):
    df = spark.createDataFrame(cp.synthetic_rows(5, 1), cp.SYNTHETIC_SCHEMA)
    with pytest.raises(ValueError, match="alignement"):
        cp.attach_msisdn(df, CUSTOMERS)


def test_lecture_csv_kaggle(spark, tmp_path):
    ids = [f"{i:04d}-ABCDE" for i in range(5)]
    path = kaggle_csv(tmp_path / "telco.csv", ids, blank_total_for=ids[0])
    df = cp.read_kaggle(spark, path)
    assert df.columns == cp.PROFILE_COLUMNS
    rows = {r.customer_id: r for r in df.collect()}
    assert rows[ids[0]].total_charges == 0.0           # TotalCharges vide -> 0.0
    assert rows[ids[1]].churn_label == 1 and rows[ids[0]].churn_label == 0
    assert isinstance(rows[ids[1]].tenure_months, int)
    out = cp.build_client_profile(df, [f"06000000{i:02d}" for i in range(5)], "kaggle")
    assert {r.source for r in out.collect()} == {"kaggle"}


def test_csv_sans_les_bonnes_colonnes(spark, tmp_path):
    (tmp_path / "x.csv").write_text("a,b\n1,2\n")
    with pytest.raises(ValueError, match="colonnes absentes"):
        cp.read_kaggle(spark, f"file://{tmp_path}/x.csv")


def test_csv_exists(spark, tmp_path):
    (tmp_path / "ok.csv").write_text("x")
    assert cp.csv_exists(spark, f"file://{tmp_path}/ok.csv") is True
    assert cp.csv_exists(spark, f"file://{tmp_path}/absent.csv") is False


def test_main_synthetique_puis_jointure_avec_les_cdr(spark, monkeypatch):
    monkeypatch.setattr(cp.SparkSession, "stop", lambda self: None)
    monkeypatch.setattr(sys, "argv", ["job", "--synthetic"])
    cp.main()
    monkeypatch.setattr(sys, "argv", ["job", "--synthetic"])
    cp.main()                                           # rejouable : la table est remplacée, pas doublée
    r = spark.sql("SELECT COUNT(*) n, COUNT(DISTINCT caller_msisdn) d, MIN(source) s FROM telecom.client_profile").first()
    assert r.n == r.d == 7043 and r.s == "synthetic"
    # Alignement : les appelants de VRAIS CDR du simulateur ont tous un profil (c'est le but de la table)
    rng = random.Random(11)
    ts = datetime(2026, 11, 20, 10, 0, 0)
    callers = {sim.make_cdr(rng, ts)[0]["caller_msisdn"] for _ in range(1500)}
    spark.createDataFrame([(c,) for c in callers], ["caller_msisdn"]).createOrReplaceTempView("cdr_simulateur")
    orphelins = spark.sql("SELECT COUNT(*) FROM cdr_simulateur c LEFT JOIN telecom.client_profile p "
                          "ON p.caller_msisdn = c.caller_msisdn WHERE p.caller_msisdn IS NULL").first()[0]
    assert len(callers) > 1000 and orphelins == 0


def test_main_prend_le_csv_kaggle_quand_il_existe(spark, tmp_path, monkeypatch):
    monkeypatch.setattr(cp.SparkSession, "stop", lambda self: None)
    ids = [f"{i:04d}-KAGGL" for i in range(len(CUSTOMERS))]
    path = kaggle_csv(tmp_path / "telco_full.csv", ids)
    monkeypatch.setattr(sys, "argv", ["job", "--csv", path])
    cp.main()
    r = spark.sql("SELECT COUNT(*) n, MIN(source) s FROM telecom.client_profile").first()
    assert r.n == 7043 and r.s == "kaggle"


def test_args_par_defaut(monkeypatch):
    monkeypatch.setattr(sys, "argv", ["job"])
    a = cp.parse_args()
    assert a.synthetic is False and a.csv.endswith("WA_Fn-UseC_-Telco-Customer-Churn.csv")

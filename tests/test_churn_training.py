"""churn_training : jeu d'entraînement, folds stratifiés, pipeline, métriques et choix du seuil."""
import pytest
from pyspark.sql import functions as F

import churn_training as ct

AS_OF = "2026-11-22"

PROFILE_BASE = {
    "gender": "Female", "senior_citizen": 0, "partner": "Yes", "dependents": "No", "tenure_months": 12,
    "phone_service": "Yes", "multiple_lines": "No", "internet_service": "DSL", "online_security": "No",
    "online_backup": "No", "device_protection": "No", "tech_support": "No", "streaming_tv": "No",
    "streaming_movies": "No", "contract": "Month-to-month", "paperless_billing": "Yes",
    "payment_method": "Electronic check", "monthly_charges": 50.0, "total_charges": 600.0, "churn_label": 0,
}


def _profile(spark, rows):
    full = [{**PROFILE_BASE, "customer_id": f"C{i:04d}", **r} for i, r in enumerate(rows)]
    cols = ["caller_msisdn", "customer_id", *PROFILE_BASE]
    return spark.createDataFrame([tuple(r[c] for c in cols) for r in full], cols)


def _synthetic(spark, n=400):
    """Jeu jouet avec un vrai signal : contrat mensuel + faible ancienneté = churn."""
    rows = []
    for i in range(n):
        mensuel = i % 2 == 0
        tenure = (i * 7) % 72
        churn = int(mensuel and tenure < 30)
        rows.append({"caller_msisdn": f"06{i:08d}", "contract": "Month-to-month" if mensuel else "Two year",
                     "tenure_months": tenure, "monthly_charges": 30.0 + (i % 50), "churn_label": churn,
                     "total_charges": None if i % 97 == 0 else 100.0 * tenure})
    return ct.build_training_set(_profile(spark, rows), _empty_cdr(spark), AS_OF)


def _empty_cdr(spark):
    from conftest import CDR_SCHEMA
    return spark.createDataFrame([], CDR_SCHEMA)


def test_jeu_entrainement_jointure_gauche(spark, make_cdr):
    prof = _profile(spark, [{"caller_msisdn": "0600000001", "churn_label": 1},
                            {"caller_msisdn": "0600000002"}])          # aucun appel
    cdr = make_cdr([{"caller_msisdn": "0600000001", "call_start": "2026-11-22 10:00:00"}] * 3)
    rows = {r.caller_msisdn: r for r in ct.build_training_set(prof, cdr, AS_OF).collect()}
    assert set(rows) == {"0600000001", "0600000002"}
    assert rows["0600000001"].nb_appels == 3.0 and rows["0600000001"].churn_label == 1
    sans = rows["0600000002"]
    assert sans.nb_appels == 0.0 and sans.jours_depuis_dernier_appel == float(ct.WINDOW_DAYS)
    assert set(ct.INPUT_COLUMNS) <= set(rows["0600000002"].asDict())


def test_folds_stratifies(spark):
    df = spark.createDataFrame([(i, int(i % 4 == 0)) for i in range(1000)], ["id", "churn_label"])
    stats = (ct.add_stratified_folds(df, k=5).groupBy("fold")
             .agg(F.count("*").alias("n"), F.avg("churn_label").alias("taux")).collect())
    assert sorted(r.fold for r in stats) == [0, 1, 2, 3, 4]
    for r in stats:
        assert r.n == 200 and r.taux == pytest.approx(0.25)


def test_split_stratifie(spark):
    df = spark.createDataFrame([(i, int(i % 4 == 0)) for i in range(1000)], ["id", "churn_label"])
    train, test = ct.stratified_split(df)
    assert test.count() == 200 and train.count() == 800
    assert test.agg(F.avg("churn_label")).first()[0] == pytest.approx(0.25)
    assert train.join(test, "id").count() == 0


def test_confusion_metrics():
    m = ct.confusion_metrics([0.9, 0.8, 0.3, 0.6, 0.1], [1, 0, 1, 1, 0], threshold=0.5)
    assert (m["tp"], m["fp"], m["fn"], m["tn"]) == (2, 1, 1, 1)
    assert m["precision"] == pytest.approx(2 / 3) and m["recall"] == pytest.approx(2 / 3)
    assert m["accuracy"] == pytest.approx(0.6)
    vide = ct.confusion_metrics([0.1], [0], threshold=0.5)
    assert vide["precision"] == 0.0 and vide["recall"] == 0.0 and vide["f1"] == 0.0


def test_choix_du_seuil():
    scores = [0.9, 0.8, 0.7, 0.6, 0.4, 0.35, 0.2, 0.1]
    labels = [1, 1, 0, 1, 1, 0, 0, 0]
    best = ct.choose_threshold(scores, labels, min_recall=0.75)
    # seuil 0.6 : rappel 3/4, précision 3/4 ; seuil 0.4 : rappel 4/4, précision 4/5 -> 0.4 gagne (plus haut seuil à égalité)
    assert best["threshold"] == pytest.approx(0.4) and best["precision"] == pytest.approx(0.8)
    # rappel impossible -> meilleur F1
    assert ct.choose_threshold([0.1, 0.2], [1, 0], min_recall=1.1)["f1"] >= 0
    assert len(ct.threshold_curve(scores, labels)) == 19


def test_grilles_des_4_modeles():
    full, quick = ct.model_candidates(), ct.model_candidates(quick=True)
    assert set(full) == {"LogisticRegression", "DecisionTree", "RandomForest", "GBT"}
    assert all(len(g) >= 4 for _, g in full.values())
    assert all(len(g) == 1 for _, g in quick.values())


@pytest.mark.parametrize("name", ["LogisticRegression", "GBT"])
def test_pipeline_apprend_et_se_recharge(spark, tmp_path, name):
    data = _synthetic(spark).cache()
    train, test = ct.stratified_split(data)
    clf, grid = ct.model_candidates(quick=True)[name]
    cv_model, secondes = ct.cross_validate(train, clf, grid, k=3)
    params, cv_auc = ct.best_params(cv_model)
    assert secondes > 0 and cv_auc > 0.8 and params

    metrics, scores, labels = ct.evaluate(cv_model.bestModel, test)
    assert metrics["auc_roc"] > 0.8 and len(scores) == test.count() == len(labels)

    imp = ct.feature_importance(cv_model.bestModel, data, top=5)
    assert len(imp) == 5 and imp[0][1] >= imp[-1][1]
    assert any(n.startswith(("contract", "tenure")) for n, _ in imp[:3])

    # le modèle sauvegardé accepte des colonnes BRUTES (contrat de job_churn_scoring) et rend "probability"
    from pyspark.ml import PipelineModel
    path = str(tmp_path / "model")
    cv_model.bestModel.write().overwrite().save(path)
    reloaded = PipelineModel.load(path)
    nouveau = test.select(*ct.INPUT_COLUMNS).withColumn("contract", F.lit("Contrat inconnu"))  # valeur jamais vue
    assert reloaded.transform(nouveau).select("probability").count() == test.count()
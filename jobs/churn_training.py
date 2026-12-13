"""
churn_training : briques réutilisables pour entraîner le modèle de churn (Sprint 3).

Utilisé par le notebook notebooks/03_churn_training.ipynb (et testé par tests/test_churn_training.py).

Données d'entrée = 1 ligne par client :
  - le profil contractuel   (telecom.client_profile : contrat, ancienneté, montants, services...)
  - le comportement réseau  (features CDR sur 30 jours, calculées par job_churn_scoring.build_features)
  - l'étiquette churn_label (1 = le client est parti)

Pipeline Spark ML (identique pour les 4 algorithmes, seul le classifieur change) :
  StringIndexer -> OneHotEncoder (colonnes texte)
  Imputer (médiane, colonnes numériques)
  VectorAssembler -> StandardScaler -> classifieur

Le PipelineModel sauvegardé contient TOUTE la préparation : le job de scoring lui donne des colonnes brutes
(profil + features CDR) et lit la colonne "probability".
"""
import time

from pyspark.ml import Pipeline
from pyspark.ml.classification import (DecisionTreeClassifier, GBTClassifier, LogisticRegression,
                                       RandomForestClassifier)
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import Imputer, OneHotEncoder, StandardScaler, StringIndexer, VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.ml.tuning import CrossValidator, ParamGridBuilder
from pyspark.sql import Window, functions as F

try:
    from jobs.job_churn_scoring import FEATURE_COLUMNS as CDR_FEATURES, WINDOW_DAYS, build_features
except ImportError:  # exécution depuis jobs/ (tests)
    from job_churn_scoring import FEATURE_COLUMNS as CDR_FEATURES, WINDOW_DAYS, build_features

LABEL = "churn_label"
SEED = 42

CATEGORICAL = ["gender", "partner", "dependents", "phone_service", "multiple_lines", "internet_service",
               "online_security", "online_backup", "device_protection", "tech_support", "streaming_tv",
               "streaming_movies", "contract", "paperless_billing", "payment_method"]
NUMERIC_PROFILE = ["senior_citizen", "tenure_months", "monthly_charges", "total_charges"]
NUMERIC = NUMERIC_PROFILE + CDR_FEATURES
INPUT_COLUMNS = CATEGORICAL + NUMERIC          # colonnes que le modèle attend en entrée

# Valeurs pour un client sans aucun appel sur la période (ne devrait pas arriver, mais le modèle doit tenir)
CDR_DEFAULTS = {"nb_appels": 0, "nb_jours_actifs": 0, "duree_moy_voice_sec": 0.0, "data_total_mb": 0.0,
                "taux_echec_pct": 0.0, "taux_coupure_pct": 0.0,
                "jours_depuis_dernier_appel": WINDOW_DAYS, "ratio_activite_recente": 0.0}


# --------------------------------------------------------------------------- données
def build_training_set(profile, cdr, as_of):
    """profile : telecom.client_profile ; cdr : telecom.cdr_raw ; as_of : dernier jour observé (AAAA-MM-JJ).

    Retourne 1 ligne par client du profil : caller_msisdn + INPUT_COLUMNS + churn_label.
    Jointure GAUCHE : un client sans appel reste dans le jeu (features CDR mises aux valeurs par défaut).
    """
    feats = build_features(cdr, as_of)
    df = profile.join(feats, "caller_msisdn", "left").fillna(CDR_DEFAULTS)
    return df.select("caller_msisdn", *[F.col(c) for c in CATEGORICAL],
                     *[F.col(c).cast("double").alias(c) for c in NUMERIC],
                     F.col(LABEL).cast("int").alias(LABEL))


def add_stratified_folds(df, k=5, seed=SEED, col="fold"):
    """Ajoute une colonne fold (0..k-1) STRATIFIÉE : chaque fold a la même proportion de churners.

    Les lignes de chaque classe sont mélangées (ordre aléatoire reproductible) puis distribuées en tourniquet.
    """
    w = Window.partitionBy(LABEL).orderBy(F.rand(seed))
    return df.withColumn(col, ((F.row_number().over(w) - 1) % k).cast("int"))


def stratified_split(df, test_share_folds=1, k=5, seed=SEED):
    """Découpe train / test stratifiée : 1 fold sur k (20 % par défaut) part en test."""
    tagged = add_stratified_folds(df, k, seed, col="_split").cache()
    test = tagged.filter(F.col("_split") < test_share_folds).drop("_split")
    train = tagged.filter(F.col("_split") >= test_share_folds).drop("_split")
    return train, test


# --------------------------------------------------------------------------- pipeline
def build_pipeline(classifier):
    """Préparation commune + classifieur (qui doit lire 'features' et 'churn_label')."""
    idx = [f"{c}_idx" for c in CATEGORICAL]
    ohe = [f"{c}_ohe" for c in CATEGORICAL]
    imp = [f"{c}_imp" for c in NUMERIC]
    return Pipeline(stages=[
        StringIndexer(inputCols=CATEGORICAL, outputCols=idx, handleInvalid="keep"),
        OneHotEncoder(inputCols=idx, outputCols=ohe, handleInvalid="keep"),
        Imputer(inputCols=NUMERIC, outputCols=imp, strategy="median"),
        VectorAssembler(inputCols=ohe + imp, outputCol="assembled", handleInvalid="keep"),
        StandardScaler(inputCol="assembled", outputCol="features", withStd=True, withMean=False),
        classifier,
    ])


def model_candidates(quick=False):
    """Les 4 algorithmes du cahier des charges, avec leur grille d'hyperparamètres.

    quick=True : grilles réduites à 1 point (tests / démonstration rapide).
    """
    lr = LogisticRegression(featuresCol="features", labelCol=LABEL, maxIter=100)
    dt = DecisionTreeClassifier(featuresCol="features", labelCol=LABEL, seed=SEED)
    rf = RandomForestClassifier(featuresCol="features", labelCol=LABEL, seed=SEED)
    gbt = GBTClassifier(featuresCol="features", labelCol=LABEL, seed=SEED)
    if quick:
        grids = {
            "LogisticRegression": ParamGridBuilder().addGrid(lr.regParam, [0.01]).build(),
            "DecisionTree": ParamGridBuilder().addGrid(dt.maxDepth, [5]).build(),
            "RandomForest": ParamGridBuilder().addGrid(rf.numTrees, [20]).addGrid(rf.maxDepth, [5]).build(),
            "GBT": ParamGridBuilder().addGrid(gbt.maxIter, [10]).addGrid(gbt.maxDepth, [3]).build(),
        }
    else:
        grids = {
            "LogisticRegression": (ParamGridBuilder().addGrid(lr.regParam, [0.0, 0.01, 0.1])
                                   .addGrid(lr.elasticNetParam, [0.0, 0.5]).build()),
            "DecisionTree": (ParamGridBuilder().addGrid(dt.maxDepth, [4, 6, 8])
                             .addGrid(dt.minInstancesPerNode, [10, 50]).build()),
            "RandomForest": (ParamGridBuilder().addGrid(rf.numTrees, [50, 100])
                             .addGrid(rf.maxDepth, [6, 10]).build()),
            "GBT": (ParamGridBuilder().addGrid(gbt.maxIter, [50, 100])
                    .addGrid(gbt.maxDepth, [3, 5]).build()),
        }
    return {"LogisticRegression": (lr, grids["LogisticRegression"]),
            "DecisionTree": (dt, grids["DecisionTree"]),
            "RandomForest": (rf, grids["RandomForest"]),
            "GBT": (gbt, grids["GBT"])}


def auc_evaluator(metric="areaUnderROC"):
    return BinaryClassificationEvaluator(labelCol=LABEL, rawPredictionCol="rawPrediction", metricName=metric)


def cross_validate(train, classifier, grid, k=5, parallelism=2, seed=SEED):
    """Validation croisée k-fold STRATIFIÉE (colonne fold) sur la grille ; retourne (CrossValidatorModel, secondes)."""
    folded = add_stratified_folds(train, k, seed).cache()
    cv = CrossValidator(estimator=build_pipeline(classifier), estimatorParamMaps=grid,
                        evaluator=auc_evaluator(), numFolds=k, foldCol="fold", parallelism=parallelism, seed=seed)
    t0 = time.perf_counter()
    model = cv.fit(folded)
    elapsed = time.perf_counter() - t0
    folded.unpersist()
    return model, elapsed


def best_params(cv_model):
    """Hyperparamètres retenus par la validation croisée (lisibles)."""
    i = max(range(len(cv_model.avgMetrics)), key=lambda j: cv_model.avgMetrics[j])
    return {p.name: v for p, v in cv_model.getEstimatorParamMaps()[i].items()}, cv_model.avgMetrics[i]


# --------------------------------------------------------------------------- évaluation
def with_churn_probability(predictions):
    return predictions.withColumn("p_churn", vector_to_array("probability")[1])


def scores_and_labels(predictions):
    """(liste des probabilités de churn, liste des étiquettes) — sur le jeu de test, volume faible."""
    rows = with_churn_probability(predictions).select("p_churn", LABEL).collect()
    return [r.p_churn for r in rows], [int(r[LABEL]) for r in rows]


def confusion_metrics(scores, labels, threshold=0.5):
    """Matrice de confusion et métriques au seuil donné (prédit churn si p >= seuil)."""
    tp = fp = tn = fn = 0
    for p, y in zip(scores, labels):
        pred = p >= threshold
        if pred and y:
            tp += 1
        elif pred:
            fp += 1
        elif y:
            fn += 1
        else:
            tn += 1
    n = tp + fp + tn + fn
    precision = tp / (tp + fp) if tp + fp else 0.0
    recall = tp / (tp + fn) if tp + fn else 0.0
    f1 = 2 * precision * recall / (precision + recall) if precision + recall else 0.0
    return {"threshold": threshold, "tp": tp, "fp": fp, "tn": tn, "fn": fn,
            "accuracy": (tp + tn) / n if n else 0.0, "precision": precision, "recall": recall, "f1": f1}


def threshold_curve(scores, labels, thresholds=None):
    """Précision / rappel / F1 pour une série de seuils (0.05 à 0.95 par défaut)."""
    thresholds = thresholds or [round(0.05 * i, 2) for i in range(1, 20)]
    return [confusion_metrics(scores, labels, t) for t in thresholds]


def choose_threshold(scores, labels, min_recall=0.70, thresholds=None):
    """Seuil qui maximise la PRÉCISION tout en gardant un rappel >= min_recall.

    Logique métier : on veut contacter au moins 70 % des futurs partants (rappel), en gaspillant le moins
    d'appels de rétention possible (précision). Si aucun seuil n'atteint le rappel visé : seuil au meilleur F1.
    """
    thresholds = thresholds or [round(0.01 * i, 2) for i in range(5, 96)]
    curve = threshold_curve(scores, labels, thresholds)
    ok = [m for m in curve if m["recall"] >= min_recall]
    if ok:
        return max(ok, key=lambda m: (m["precision"], m["threshold"]))
    return max(curve, key=lambda m: m["f1"])


def evaluate(model, test, threshold=0.5):
    """AUC ROC, AUC PR et métriques au seuil, sur le jeu de test."""
    pred = model.transform(test).cache()
    out = {"auc_roc": auc_evaluator("areaUnderROC").evaluate(pred),
           "auc_pr": auc_evaluator("areaUnderPR").evaluate(pred)}
    scores, labels = scores_and_labels(pred)
    out.update(confusion_metrics(scores, labels, threshold))
    pred.unpersist()
    return out, scores, labels


# --------------------------------------------------------------------------- interprétation
def feature_names(pipeline_model, sample_df):
    """Nom lisible de chaque position du vecteur de features (ex. 'contract_ohe_Month-to-month')."""
    out =pipeline_model.transform(sample_df.limit(1))
    attrs = out.schema["assembled"].metadata["ml_attr"]["attrs"]
    names = {}
    for group in attrs.values():
        for a in group:
            names[a["idx"]] = a["name"]
    return [names[i] for i in range(len(names))]


def feature_importance(pipeline_model, sample_df, top=15):
    """Importance (arbres) ou |coefficient| (régression logistique) des features, triées décroissantes."""
    clf = pipeline_model.stages[-1]
    names = feature_names(pipeline_model, sample_df)
    if hasattr(clf, "featureImportances"):
        values = clf.featureImportances.toArray().tolist()
    else:
        values = [abs(v) for v in clf.coefficients.toArray().tolist()]
    return sorted(zip(names, values), key=lambda kv: kv[1], reverse=True)[:top]
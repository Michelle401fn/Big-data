"""
job_churn_scoring : donne à chaque client actif un score de risque de résiliation (telecom.churn_predictions).

Modèle utilisé :
  - le modèle MLlib entraîné au Sprint 3 (notebooks/03_churn_training.ipynb), s'il existe dans /data/models/churn_model_v1
    (model_version = "churn_model_v1") ; il reçoit les features CDR + le profil client (telecom.client_profile)
  - sinon, ou si le profil est absent -> score à règles simples (model_version = "rules-v0")
Ni ce job ni les DAGs Airflow ne changent quand on réentraîne : il suffit de réécrire le modèle à cet endroit.

Étapes :
  1. calcule, pour chaque client actif, des "features" sur les 30 derniers jours (build_features) ;
  2. joint le profil client, applique le modèle (ou les règles) -> churn_probability entre 0 et 1 ;
  3. écrit le résultat dans telecom.churn_predictions (une partition par date de scoring).

Contrat avec le modèle (Sprint 3, notebooks/03_churn_training.ipynb) : un PipelineModel Spark ML qui produit une
colonne "probability" (classe 1 = résiliation). Il attend les FEATURE_COLUMNS (CDR) ET le profil contractuel du client :
le job joint donc telecom.client_profile avant d'appliquer le modèle. Le fichier JSON  <MODEL_PATH>_meta  (écrit par le
notebook) donne les colonnes d'entrée et le seuil de décision, utilisé comme frontière FAIBLE / MOYEN.

Lancement (par défaut : aujourd'hui) :
  spark-submit job_churn_scoring.py
  spark-submit job_churn_scoring.py --date 2026-11-22
"""
import argparse
import json
import os
import time
from datetime import datetime, timezone

from pyspark.sql import SparkSession, functions as F

BASE = os.getenv("TELECOMBDA_BASE", "hdfs://namenode:9000/data")
OUT = f"{BASE}/processed/cdr_aggregated"
MODEL_PATH = f"{BASE}/models/churn_model_v1"
PROFILE_TABLE = "telecom.client_profile"
PROFILE_EXCLUDED = {"caller_msisdn", "customer_id", "churn_label", "source"}   # jamais donnés au modèle

WINDOW_DAYS = 30   # période observée pour décrire un client
RECENT_DAYS = 7    # "activité récente" = les 7 derniers jours
SEUIL_ELEVE = 0.70
SEUIL_MOYEN = 0.40

FEATURE_COLUMNS = ["nb_appels", "nb_jours_actifs", "duree_moy_voice_sec", "data_total_mb",
                   "taux_echec_pct", "taux_coupure_pct", "jours_depuis_dernier_appel", "ratio_activite_recente"]

DDL = f"""
CREATE EXTERNAL TABLE IF NOT EXISTS telecom.churn_predictions (
  caller_msisdn               STRING,
  churn_probability           DOUBLE,
  risk_level                  STRING,
  model_version               STRING,
  nb_appels                   BIGINT,
  nb_jours_actifs             BIGINT,
  jours_depuis_dernier_appel  INT,
  ratio_activite_recente      DOUBLE
)
PARTITIONED BY (score_date STRING)
STORED AS PARQUET
LOCATION '{OUT}/churn_predictions'
"""


def parse_args():
    p = argparse.ArgumentParser(description="Scoring de churn des clients actifs")
    p.add_argument("--date", help="jour de scoring (AAAA-MM-JJ), par défaut aujourd'hui")
    a = p.parse_args()
    a.date = a.date or datetime.now(timezone.utc).strftime("%Y-%m-%d")
    return a


def build_features(cdr, as_of):
    """cdr : colonnes de telecom.cdr_raw. as_of : jour de scoring (texte AAAA-MM-JJ).

    Un client = un numéro appelant ayant au moins un appel sur les 30 derniers jours (as_of inclus).
    ratio_activite_recente : appels des 7 derniers jours / appels attendus sur 7 jours d'après le reste de la
    période. 1.0 = activité stable ; proche de 0 = le client s'est tu.
    """
    as_of_col = F.to_date(F.lit(as_of))
    c = (cdr.withColumn("jour", F.to_date("call_start"))
         .withColumn("age_jours", F.datediff(as_of_col, F.col("jour")))
         .filter((F.col("age_jours") >= 0) & (F.col("age_jours") < WINDOW_DAYS)))

    def count_if(cond):
        return F.sum(cond.cast("int"))

    agg = c.groupBy("caller_msisdn").agg(
        F.count("*").alias("nb_appels"),
        F.countDistinct("jour").alias("nb_jours_actifs"),
        F.avg(F.when((F.col("call_type") == "VOICE") & (F.col("duration_sec") > 0),
                     F.col("duration_sec"))).alias("duree_moy_voice_sec"),
        F.sum("data_mb").alias("data_total_mb"),
        count_if(F.col("status") == "FAILED").alias("nb_failed"),
        count_if(F.col("status") == "DROPPED").alias("nb_dropped"),
        count_if(F.col("status") == "SUCCESS").alias("nb_success"),
        F.min("age_jours").alias("jours_depuis_dernier_appel"),
        count_if(F.col("age_jours") < RECENT_DAYS).alias("appels_recents"))

    attendu_7j = (F.col("nb_appels") - F.col("appels_recents")) / (WINDOW_DAYS - RECENT_DAYS) * RECENT_DAYS
    return (agg
            .withColumn("duree_moy_voice_sec", F.coalesce(F.round("duree_moy_voice_sec", 1), F.lit(0.0)))
            .withColumn("data_total_mb", F.round("data_total_mb", 1))
            .withColumn("taux_echec_pct", F.round(F.col("nb_failed") / F.col("nb_appels") * 100, 2))
            .withColumn("taux_coupure_pct",
                        F.round(F.coalesce(F.col("nb_dropped") / (F.col("nb_success") + F.col("nb_dropped")),
                                           F.lit(0.0)) * 100, 2))
            # si le client n'avait aucune activité avant la semaine récente : on le considère stable (1.0)
            .withColumn("ratio_activite_recente",
                        F.round(F.when(attendu_7j > 0, F.col("appels_recents") / attendu_7j)
                                .otherwise(F.lit(1.0)), 2))
            .select("caller_msisdn", *FEATURE_COLUMNS))


def rules_score(features):
    """Score de remplacement (Sprint 2) : un client qui n'appelle plus, ou dont l'activité s'effondre, est à risque.

    probabilité = 0.5 x inactivité + 0.5 x baisse d'activité, chacune ramenée entre 0 et 1.
    Ce n'est PAS un modèle appris : il sera remplacé par MLlib au Sprint 3.
    """
    inactivite = F.least(F.col("jours_depuis_dernier_appel") / F.lit(float(WINDOW_DAYS - 1)), F.lit(1.0))
    baisse = F.greatest(F.lit(0.0), F.lit(1.0) - F.col("ratio_activite_recente"))
    baisse = F.least(baisse, F.lit(1.0))
    return features.withColumn("churn_probability", F.round(0.5 * inactivite + 0.5 * baisse, 4)), "rules-v0"


def model_exists(spark, path):
    jvm = spark._jvm
    p = jvm.org.apache.hadoop.fs.Path(path)
    return p.getFileSystem(spark._jsc.hadoopConfiguration()).exists(p)


def load_model_meta(spark, model_path=None):
    """Métadonnées du modèle (dict) écrites par le notebook, ou None si absentes / illisibles."""
    path = f"{model_path or MODEL_PATH}_meta"
    if not model_exists(spark, path):
        return None
    try:
        return json.loads(spark.read.text(path).first()[0])
    except Exception as exc:  # métadonnées abîmées : le scoring continue avec les seuils par défaut
        print(f">> Métadonnées illisibles ({path}) : {exc}")
        return None


def load_profile(spark):
    """Profil contractuel des clients, ou None si la table n'existe pas encore."""
    if not spark.catalog.tableExists(PROFILE_TABLE):
        return None
    return spark.table(PROFILE_TABLE)


def attach_profile(features, profile, meta=None):
    """Ajoute aux features CDR les colonnes de profil attendues par le modèle (jointure gauche, profil diffusé).

    Un client sans profil garde des colonnes vides : le pipeline les gère (Imputer / StringIndexer 'keep').
    """
    if profile is None:
        return features
    if meta and meta.get("input_columns"):
        wanted = [c for c in meta["input_columns"] if c not in FEATURE_COLUMNS]
    else:
        wanted = [c for c in profile.columns if c not in PROFILE_EXCLUDED]
    cols = [c for c in wanted if c in profile.columns and c not in features.columns]
    return features.join(F.broadcast(profile.select("caller_msisdn", *cols)), "caller_msisdn", "left")


def score(spark, features, profile=None, meta=None):
    """Retourne (DataFrame avec churn_probability, nom de la version du modèle)."""
    if model_exists(spark, MODEL_PATH):
        from pyspark.ml import PipelineModel
        from pyspark.ml.functions import vector_to_array
        model = PipelineModel.load(MODEL_PATH)
        if profile is None:
            profile = load_profile(spark)
        if profile is None:
            print(f">> ATTENTION : {PROFILE_TABLE} absente : le modèle a besoin du profil -> score à règles (rules-v0)")
            return rules_score(features)
        inputs = attach_profile(features, profile, meta)
        scored = (model.transform(inputs)
                  .withColumn("churn_probability", F.round(vector_to_array("probability")[1], 4)))
        return scored, (meta or {}).get("model_version", "churn_model_v1")
    print(f">> Aucun modèle dans {MODEL_PATH} : score à règles (rules-v0) utilisé en attendant le Sprint 3")
    return rules_score(features)


def medium_threshold(meta):
    """Frontière FAIBLE / MOYEN : le seuil de décision du modèle s'il est connu (et < SEUIL_ELEVE), sinon SEUIL_MOYEN."""
    t = (meta or {}).get("threshold")
    if isinstance(t, (int, float)) and 0 < t < SEUIL_ELEVE:
        return float(t)
    return SEUIL_MOYEN


def finalize(scored, model_version, as_of, seuil_moyen=SEUIL_MOYEN):
    level = (F.when(F.col("churn_probability") >= SEUIL_ELEVE, "ELEVE")
             .when(F.col("churn_probability") >= seuil_moyen, "MOYEN")
             .otherwise("FAIBLE"))
    return (scored.withColumn("risk_level", level)
            .withColumn("model_version", F.lit(model_version))
            .withColumn("score_date", F.lit(as_of))
            .select("caller_msisdn", "churn_probability", "risk_level", "model_version",
                    "nb_appels", "nb_jours_actifs",
                    F.col("jours_depuis_dernier_appel").cast("int").alias("jours_depuis_dernier_appel"),
                    "ratio_activite_recente", "score_date"))  # partition en dernier


def main():
    args = parse_args()
    t0 = time.perf_counter()

    spark = (SparkSession.builder.appName("job_churn_scoring").enableHiveSupport()
             .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
             .config("spark.hadoop.hive.exec.dynamic.partition.mode", "nonstrict")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    spark.sql(DDL)

    cdr = spark.table("telecom.cdr_raw")
    print(f">> Scoring au {args.date} (clients actifs sur les {WINDOW_DAYS} derniers jours)")
    features = build_features(cdr, args.date)
    meta = load_model_meta(spark)
    scored, version = score(spark, features, meta=meta)
    seuil = medium_threshold(meta) if version != "rules-v0" else SEUIL_MOYEN
    print(f">> Modèle : {version} | niveaux : ELEVE >= {SEUIL_ELEVE}, MOYEN >= {seuil}")
    result = finalize(scored, version, args.date, seuil)
    result.write.mode("overwrite").insertInto("telecom.churn_predictions")

    stats = spark.sql(f"SELECT COUNT(*) AS clients, model_version FROM telecom.churn_predictions "
                      f"WHERE score_date = '{args.date}' GROUP BY model_version").first()
    n = stats.clients if stats else 0
    print(f"\n>> Terminé en {time.perf_counter() - t0:.1f} s | {n} clients scorés | modèle : "
          f"{stats.model_version if stats else '-'}")

    print("\n== Répartition par niveau de risque")
    spark.sql(f"SELECT risk_level, COUNT(*) AS nb_clients, ROUND(AVG(churn_probability), 3) AS proba_moy "
              f"FROM telecom.churn_predictions WHERE score_date = '{args.date}' "
              f"GROUP BY risk_level ORDER BY proba_moy DESC").show(truncate=False)
    print("== Les 10 clients les plus à risque")
    spark.sql(f"SELECT caller_msisdn, churn_probability, risk_level, nb_appels, "
              f"jours_depuis_dernier_appel, ratio_activite_recente FROM telecom.churn_predictions "
              f"WHERE score_date = '{args.date}' ORDER BY churn_probability DESC, caller_msisdn LIMIT 10"
              ).show(truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()
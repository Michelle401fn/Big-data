"""
job_client_profile : table de référence des clients (telecom.client_profile), une ligne par client.

Pourquoi ? Le simulateur génère les appels de 7 043 clients (simulator.cdr_simulator.CUSTOMERS), soit la taille du
dataset Kaggle "Telco Customer Churn". Cette table rattache à chaque numéro (MSISDN) son profil d'abonné
(contrat, ancienneté, facture...) et l'étiquette de résiliation connue : c'est la matière d'entraînement du modèle
de churn (Sprint 3), jointe aux features calculées depuis les CDR (job_churn_scoring.build_features).

Deux sources, avec le MÊME schéma de sortie (colonne `source` pour les distinguer) :
  - le CSV Kaggle, s'il est présent (source = "kaggle") ;
  - sinon un profil SYNTHÉTIQUE reproductible (source = "synthetic"), pour que le pipeline tourne de bout en bout.
    Ses valeurs sont inventées : à ne pas présenter comme les données du dataset Kaggle.

Alignement client <-> numéro : les 7 043 customerID du CSV sont triés par ordre alphabétique, puis associés, dans cet
ordre, aux 7 043 numéros du simulateur (eux aussi triés). Le résultat ne dépend donc ni de l'ordre des lignes du fichier
ni du nombre de partitions Spark. Le job REFUSE un CSV qui n'a pas exactement 7 043 lignes.

Lancement :
  spark-submit job_client_profile.py                                    # CSV Kaggle si présent, sinon synthétique
  spark-submit job_client_profile.py --csv file:///opt/telecombda/data/WA_Fn-UseC_-Telco-Customer-Churn.csv
  spark-submit job_client_profile.py --synthetic                        # force le profil synthétique
"""
import argparse
import os
import random
import time

from pyspark.sql import SparkSession, Window, functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

try:                                       # dans les conteneurs : PYTHONPATH=/opt/telecombda
    from simulator.cdr_simulator import CUSTOMERS
except ImportError:                        # exécution directe depuis jobs/
    import sys
    sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "simulator"))
    from cdr_simulator import CUSTOMERS

BASE = os.getenv("TELECOMBDA_BASE", "hdfs://namenode:9000/data")
OUT = f"{BASE}/processed/client_profile"
DEFAULT_CSV = "file:///opt/telecombda/data/WA_Fn-UseC_-Telco-Customer-Churn.csv"  # ./data est monté dans les conteneurs

DDL = f"""
CREATE EXTERNAL TABLE IF NOT EXISTS telecom.client_profile (
  caller_msisdn      STRING,
  customer_id        STRING,
  gender             STRING,
  senior_citizen     INT,
  partner            STRING,
  dependents         STRING,
  tenure_months      INT,
  phone_service      STRING,
  multiple_lines     STRING,
  internet_service   STRING,
  online_security    STRING,
  online_backup      STRING,
  device_protection  STRING,
  tech_support       STRING,
  streaming_tv       STRING,
  streaming_movies   STRING,
  contract           STRING,
  paperless_billing  STRING,
  payment_method     STRING,
  monthly_charges    DOUBLE,
  total_charges      DOUBLE,
  churn_label        INT,
  source             STRING
)
STORED AS PARQUET
LOCATION '{OUT}'
"""

# Colonnes du CSV Kaggle -> colonnes de la table
KAGGLE_COLUMNS = {
    "customerID": "customer_id", "gender": "gender", "SeniorCitizen": "senior_citizen", "Partner": "partner",
    "Dependents": "dependents", "tenure": "tenure_months", "PhoneService": "phone_service",
    "MultipleLines": "multiple_lines", "InternetService": "internet_service", "OnlineSecurity": "online_security",
    "OnlineBackup": "online_backup", "DeviceProtection": "device_protection", "TechSupport": "tech_support",
    "StreamingTV": "streaming_tv", "StreamingMovies": "streaming_movies", "Contract": "contract",
    "PaperlessBilling": "paperless_billing", "PaymentMethod": "payment_method",
    "MonthlyCharges": "monthly_charges", "TotalCharges": "total_charges", "Churn": "churn_label",
}
PROFILE_COLUMNS = list(KAGGLE_COLUMNS.values())

_NON_STRING = {"senior_citizen": IntegerType(), "tenure_months": IntegerType(), "monthly_charges": DoubleType(),
               "total_charges": DoubleType(), "churn_label": IntegerType()}
SYNTHETIC_SCHEMA = StructType([StructField(c, _NON_STRING.get(c, StringType())) for c in PROFILE_COLUMNS])


def parse_args():
    p = argparse.ArgumentParser(description="Table de référence des clients (profil + étiquette de churn)")
    p.add_argument("--csv", default=DEFAULT_CSV, help="CSV Kaggle Telco Customer Churn (file:// ou hdfs://)")
    p.add_argument("--synthetic", action="store_true", help="ignore le CSV et fabrique un profil synthétique")
    p.add_argument("--seed", type=int, default=2026, help="graine du profil synthétique")
    return p.parse_args()


def csv_exists(spark, path):
    jvm = spark._jvm
    p = jvm.org.apache.hadoop.fs.Path(path)
    return p.getFileSystem(spark._jsc.hadoopConfiguration()).exists(p)


def read_kaggle(spark, path):
    """Lit le CSV Kaggle et retourne un DataFrame aux colonnes de PROFILE_COLUMNS (types propres)."""
    raw = spark.read.option("header", True).csv(path)
    missing = set(KAGGLE_COLUMNS) - set(raw.columns)
    if missing:
        raise ValueError(f"colonnes absentes du CSV : {sorted(missing)}")
    df = raw.select([F.trim(F.col(k)).alias(v) for k, v in KAGGLE_COLUMNS.items()])
    return (df.withColumn("senior_citizen", F.col("senior_citizen").cast("int"))
            .withColumn("tenure_months", F.col("tenure_months").cast("int"))
            .withColumn("monthly_charges", F.col("monthly_charges").cast("double"))
            # 11 lignes Kaggle ont TotalCharges vide (clients à 0 mois d'ancienneté) : cast -> NULL -> 0.0
            .withColumn("total_charges", F.coalesce(F.col("total_charges").cast("double"), F.lit(0.0)))
            .withColumn("churn_label", F.when(F.col("churn_label") == "Yes", 1).otherwise(0)))


def synthetic_rows(n, seed=2026):
    """n profils inventés, reproductibles. Le churn dépend (de façon plausible) du contrat et de l'ancienneté,
    pour que le modèle du Sprint 3 ait quelque chose à apprendre ; le taux global vise ~26,5 % comme Kaggle."""
    rng = random.Random(seed)
    yn = lambda p: "Yes" if rng.random() < p else "No"  # noqa: E731
    rows = []
    for i in range(n):
        contract = rng.choices(["Month-to-month", "One year", "Two year"], [0.55, 0.21, 0.24])[0]
        tenure = rng.randint(0, 72) if contract != "Month-to-month" else min(72, int(rng.expovariate(1 / 25)))
        internet = rng.choices(["DSL", "Fiber optic", "No"], [0.34, 0.44, 0.22])[0]
        phone = yn(0.90)
        has_net = internet != "No"
        addon = lambda: yn(0.4) if has_net else "No internet service"  # noqa: E731
        monthly = round((20 if not has_net else 45) + (25 if internet == "Fiber optic" else 0)
                        + rng.uniform(0, 30), 2)
        p_churn = {"Month-to-month": 0.42, "One year": 0.11, "Two year": 0.03}[contract]
        p_churn *= 1.3 if tenure < 12 else (0.7 if tenure > 48 else 1.0)
        p_churn *= 0.95                      # calage du taux global autour de 26-27 %
        rows.append((
            f"SYN-{i:05d}", rng.choice(["Female", "Male"]), int(rng.random() < 0.16), yn(0.48), yn(0.30), tenure,
            phone, ("No phone service" if phone == "No" else yn(0.42)), internet,
            addon(), addon(), addon(), addon(), addon(), addon(),
            contract, yn(0.59),
            rng.choice(["Electronic check", "Mailed check", "Bank transfer (automatic)", "Credit card (automatic)"]),
            monthly, round(monthly * tenure, 2), int(rng.random() < min(p_churn, 0.95))))
    return rows


def read_synthetic(spark, n, seed):
    return spark.createDataFrame(synthetic_rows(n, seed), SYNTHETIC_SCHEMA)


def attach_msisdn(profile, msisdns):
    """Associe chaque client (trié par customer_id) à un numéro (trié). Lève ValueError si les effectifs diffèrent."""
    n_profiles = profile.count()
    if n_profiles != len(msisdns):
        raise ValueError(f"{n_profiles} clients dans le profil mais {len(msisdns)} numéros dans le simulateur : "
                         f"l'alignement client <-> numéro serait faux")
    spark = profile.sparkSession
    numbers = spark.createDataFrame([(i + 1, m) for i, m in enumerate(sorted(msisdns))], ["rn", "caller_msisdn"])
    w = Window.orderBy("customer_id")      # fenêtre globale : volume minuscule (7 043 lignes)
    ranked = profile.withColumn("rn", F.row_number().over(w))
    return ranked.join(numbers, "rn").drop("rn")


def build_client_profile(profile, msisdns, source):
    out = attach_msisdn(profile, msisdns).withColumn("source", F.lit(source))
    return out.select("caller_msisdn", *PROFILE_COLUMNS, "source")


def main():
    args = parse_args()
    t0 = time.perf_counter()
    spark = (SparkSession.builder.appName("job_client_profile").enableHiveSupport().getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    spark.sql("CREATE DATABASE IF NOT EXISTS telecom")
    spark.sql(DDL)

    if not args.synthetic and csv_exists(spark, args.csv):
        print(f">> Source : CSV Kaggle ({args.csv})")
        profile, source = read_kaggle(spark, args.csv), "kaggle"
    else:
        raison = "--synthetic demandé" if args.synthetic else f"CSV introuvable ({args.csv})"
        print(f">> ATTENTION : profil SYNTHÉTIQUE utilisé ({raison}). Valeurs inventées, pas celles de Kaggle.")
        profile, source = read_synthetic(spark, len(CUSTOMERS), args.seed), "synthetic"

    result = build_client_profile(profile, CUSTOMERS, source)
    result.write.mode("overwrite").insertInto("telecom.client_profile")

    stats = spark.sql("SELECT COUNT(*) AS clients, COUNT(DISTINCT caller_msisdn) AS numeros, "
                      "ROUND(AVG(churn_label) * 100, 1) AS taux_churn_pct, MIN(source) AS source "
                      "FROM telecom.client_profile").first()
    print(f"\n>> Terminé en {time.perf_counter() - t0:.1f} s | {stats.clients} clients ({stats.numeros} numéros distincts) "
          f"| taux de churn connu : {stats.taux_churn_pct} % | source : {stats.source}")
    spark.sql("SELECT contract, COUNT(*) AS nb_clients, ROUND(AVG(churn_label) * 100, 1) AS taux_churn_pct "
              "FROM telecom.client_profile GROUP BY contract ORDER BY taux_churn_pct DESC").show(truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()

"""
Les 3 DAGs du pipeline batch TelecomBDA (un DAG = un enchaînement de tâches planifié).

  cdr_ingestion_hourly  toutes les heures      ingestion Kafka -> HDFS, puis MSCK REPAIR (Hive voit les nouveaux jours)
  daily_batch           chaque jour à 02h00    KPIs journaliers, puis analyse par cellule (pour la veille)
  weekly_batch          chaque lundi à 03h00   top 100 clients, puis scoring de churn (pour la semaine écoulée)

Chaque tâche lance un job Spark avec spark-submit. Les dates sont passées explicitement ({{ ds }}) : relancer une
tâche, ou rattraper un jour manqué, recalcule exactement le même jour (les jobs sont rejouables).
Un seul job à la fois (SequentialExecutor) : le cluster Spark n'a que 4 coeurs.
"""
from datetime import timedelta

import pendulum
from airflow import DAG
from airflow.operators.bash import BashOperator

JOBS = "/opt/telecombda/jobs"

DEFAULT_ARGS = {
    "owner": "telecombda",
    "retries": 2,                          # une panne passagère (ex : metastore Hive) ne casse pas la journée
    "retry_delay": timedelta(minutes=2),
}


def spark_task(task_id, script, args=""):
    """Une tâche = un spark-submit. Un code retour différent de 0 fait échouer la tâche."""
    return BashOperator(task_id=task_id, bash_command=f"spark-submit {JOBS}/{script} {args}".strip())


def make_dag(dag_id, schedule, description, max_active_runs=1):
    return DAG(dag_id=dag_id, description=description, schedule=schedule,
               start_date=pendulum.datetime(2026, 11, 1, tz="UTC"),
               catchup=False,                # on ne rejoue pas tout le passé au premier démarrage
               max_active_runs=max_active_runs, default_args=DEFAULT_ARGS,
               tags=["telecombda"])


# ------------------------------------------------------------------ 1) Ingestion, toutes les heures
with make_dag("cdr_ingestion_hourly", "0 * * * *",
              "Kafka (cdr-events) -> HDFS Parquet, puis MSCK REPAIR de telecom.cdr_raw") as ingestion:
    ingest = spark_task("ingest_cdr", "job_cdr_ingestion.py")
    repair = spark_task("repair_partitions", "repair_partitions.py")
    ingest >> repair

# ------------------------------------------------------------------ 2) Batch quotidien, 02h00
# {{ ds }} = date logique de l'exécution = la VEILLE pour un DAG qui tourne à 02h00.
with make_dag("daily_batch", "0 2 * * *",
              "KPIs réseau et performance des cellules de la veille") as daily:
    kpi = spark_task("daily_kpi", "job_daily_kpi.py", "--date {{ ds }}")
    cells = spark_task("cell_analysis", "job_cell_analysis.py", "--date {{ ds }}")
    kpi >> cells

# ------------------------------------------------------------------ 3) Batch hebdomadaire, lundi 03h00
# {{ ds }} = le lundi de la semaine qui vient de se terminer ; ds + 6 jours = son dimanche (date de scoring).
with make_dag("weekly_batch", "0 3 * * 1",
              "Top 100 clients et scoring de churn de la semaine écoulée") as weekly:
    top = spark_task("top_clients", "job_top_clients.py", "--date {{ ds }}")
    churn = spark_task("churn_scoring", "job_churn_scoring.py", "--date {{ macros.ds_add(ds, 6) }}")
    top >> churn

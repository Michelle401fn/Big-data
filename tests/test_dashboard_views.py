"""setup_dashboard_views : chaque vue des dashboards se compile sur les VRAIS schémas des tables du pipeline."""
import sys

import job_cell_analysis
import job_churn_scoring
import job_client_profile
import job_daily_kpi
import job_dashboard_marts
import job_stream_alerts
import job_top_clients
import setup_dashboard_views as dv

METRICS_DDL = """CREATE TABLE IF NOT EXISTS telecom.churn_model_metrics (
  model_name STRING, cv_auc DOUBLE, auc_roc DOUBLE, auc_pr DOUBLE, accuracy_score DOUBLE, precision_score DOUBLE,
  recall_score DOUBLE, f1_score DOUBLE, threshold DOUBLE, train_sec DOUBLE, best_params STRING, selected BOOLEAN,
  as_of STRING, trained_at TIMESTAMP) STORED AS PARQUET"""


def _create_source_tables(spark):
    spark.sql("CREATE DATABASE IF NOT EXISTS telecom")
    for ddl in (job_daily_kpi.DDL_DAILY, job_daily_kpi.DDL_HOURLY, job_cell_analysis.DDL, job_top_clients.DDL,
                job_client_profile.DDL, job_churn_scoring.DDL, job_stream_alerts.DDL,
                job_dashboard_marts.DDL_HOME_ZONE, job_dashboard_marts.DDL_REVENUE, job_dashboard_marts.DDL_INCIDENTS,
                METRICS_DDL):
        spark.sql(ddl)


def test_toutes_les_vues_se_compilent(spark):
    _create_source_tables(spark)
    crees = dv.create_views(spark)
    assert set(crees) == set(dv.VIEWS) and len(crees) == 10
    for name in crees:
        spark.table(f"telecom.{name}").limit(1).collect()        # analyse + exécution : erreur si colonne absente
    cols = {name: set(spark.table(f"telecom.{name}").columns) for name in crees}
    assert {"jour", "ville", "taux_coupure_pct"} <= cols["v_kpi_jour"]
    assert {"cellule_num", "indice_charge", "statut"} <= cols["v_cellules"]
    assert "derniere_semaine" in cols["v_top_clients"]
    assert {"tranche_proba", "risk_level", "contract", "ville"} <= cols["v_churn_scores"]
    assert {"duree_min", "statut"} <= cols["v_incidents"]


def test_vues_sur_des_donnees(spark):
    _create_source_tables(spark)
    dv.create_views(spark)
    spark.sql("INSERT OVERWRITE TABLE telecom.top_clients PARTITION (week_start='2026-11-30') "
              "VALUES ('VOICE', 1, '0600000001', 12.345, 'minutes', 3, 2)")
    spark.sql("INSERT OVERWRITE TABLE telecom.top_clients PARTITION (week_start='2026-12-07') "
              "VALUES ('VOICE', 1, '0600000002', 50.0, 'minutes', 9, 5)")
    try:
        rows = {r.caller_msisdn: r for r in spark.table("telecom.v_top_clients").collect()}
        assert rows["0600000002"].derniere_semaine is True and rows["0600000001"].derniere_semaine is False
        assert rows["0600000001"].valeur == 12.3
    finally:   # on ne laisse pas ces semaines aux autres tests qui utilisent top_clients
        for w in ("2026-11-30", "2026-12-07"):
            spark.sql(f"ALTER TABLE telecom.top_clients DROP IF EXISTS PARTITION (week_start='{w}')")


def test_main(spark, keep_spark_alive, monkeypatch, capsys):
    _create_source_tables(spark)
    monkeypatch.setattr(sys, "argv", ["setup_dashboard_views.py"])
    dv.main()
    assert "v_churn_scores" in capsys.readouterr().out
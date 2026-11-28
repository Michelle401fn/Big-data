"""main() de chaque job, de bout en bout, sur un Hive local : DDL, lecture de cdr_raw, insertInto, rejouabilité."""
import sys

import pytest

import job_cell_analysis as ca
import job_churn_scoring as ch
import job_daily_kpi as kpi
import job_top_clients as tc
import repair_partitions


def run(module, monkeypatch, *args):
    monkeypatch.setattr(sys, "argv", ["job", *args])
    module.main()


def test_setup_cdr_raw_cree_la_table(spark, cdr_table):
    assert cdr_table.count() == 60
    assert spark.sql("SHOW PARTITIONS telecom.cdr_raw").count() == 5


def test_repair_partitions(spark, cdr_table, keep_spark_alive, capsys):
    repair_partitions.main()
    assert "5 partitions" in capsys.readouterr().out


def test_daily_kpi_main_et_rejouable(spark, cdr_table, keep_spark_alive, monkeypatch):
    run(kpi, monkeypatch, "--date", "2026-11-16")
    run(kpi, monkeypatch, "--date", "2026-11-16")          # rejeu : le jour est remplacé, pas dupliqué
    run(kpi, monkeypatch, "--start-date", "2026-11-17", "--end-date", "2026-11-18")
    jours = {r.kpi_date: r.n for r in spark.sql(
        "SELECT kpi_date, SUM(nb_appels) n FROM telecom.cdr_daily_kpi GROUP BY kpi_date").collect()}
    assert jours == {"2026-11-16": 12, "2026-11-17": 12, "2026-11-18": 12}
    assert spark.sql("SELECT COUNT(*) FROM telecom.cdr_hourly_volume").first()[0] > 0


def test_daily_kpi_all(spark, cdr_table, keep_spark_alive, monkeypatch):
    run(kpi, monkeypatch, "--all")
    assert spark.sql("SELECT COUNT(DISTINCT kpi_date) FROM telecom.cdr_daily_kpi").first()[0] == 5


def test_cell_analysis_main(spark, cdr_table, keep_spark_alive, monkeypatch):
    run(ca, monkeypatch, "--all")
    run(ca, monkeypatch, "--date", "2026-11-16", "--cache")
    assert spark.sql("SELECT COUNT(*) FROM telecom.cell_performance").first()[0] == 10   # 5 jours x 2 cellules
    assert spark.sql("SELECT SUM(nb_appels) FROM telecom.cell_performance").first()[0] == 60


def test_top_clients_main(spark, cdr_table, keep_spark_alive, monkeypatch):
    run(tc, monkeypatch, "--date", "2026-11-18")
    run(tc, monkeypatch, "--all")
    semaines = {r.week_start for r in spark.sql("SELECT DISTINCT week_start FROM telecom.top_clients").collect()}
    assert semaines == {"2026-11-16"}                      # les 5 jours tombent dans la même semaine
    assert spark.sql("SELECT COUNT(*) FROM telecom.top_clients WHERE type_usage='VOICE' AND rang=1").first()[0] == 1


def test_churn_main_regles_puis_rejeu(spark, cdr_table, keep_spark_alive, monkeypatch):
    run(ch, monkeypatch, "--date", "2026-11-22")
    run(ch, monkeypatch, "--date", "2026-11-22")
    r = spark.sql("SELECT COUNT(*) n, COUNT(DISTINCT caller_msisdn) d, MIN(model_version) v "
                  "FROM telecom.churn_predictions WHERE score_date='2026-11-22'").first()
    assert r.n == r.d == 4 and r.v == "rules-v0"
    assert spark.sql("SELECT MAX(churn_probability) FROM telecom.churn_predictions").first()[0] <= 1.0

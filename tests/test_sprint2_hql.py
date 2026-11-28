"""queries/sprint2.hql : chaque requête s'exécute sans erreur sur les tables réellement produites par les jobs.

Limite assumée : la validation tourne sur Spark SQL (pas de HiveServer2 en test). Les requêtes n'utilisent que des
constructions communes à Spark SQL et Hive 2.3 (fenêtres, HAVING, JOIN, sous-requêtes dans FROM).
"""
import os
import re
import sys

import pytest
from pyspark.sql import SparkSession

import job_cell_analysis as ca
import job_churn_scoring as ch
import job_daily_kpi as kpi
import job_top_clients as tc

HQL = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "queries", "sprint2.hql")
VARS = {"jour": "2026-11-18", "debut": "2026-11-16", "fin": "2026-11-22", "semaine": "2026-11-16",
        "date_score": "2026-11-22"}


def statements():
    text = "\n".join(ln for ln in open(HQL, encoding="utf-8").read().splitlines() if not ln.strip().startswith("--"))
    text = re.sub(r"\$\{hivevar:(\w+)\}", lambda m: VARS[m.group(1)], text)
    return [s.strip() for s in text.split(";") if s.strip()]


@pytest.fixture(scope="module")
def tables(spark, cdr_table):
    """Lance les 4 jobs une fois (spark.stop() neutralisé : la session est partagée) pour remplir les tables."""
    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(SparkSession, "stop", lambda self: None)
        for module, args in ((kpi, ["--all"]), (ca, ["--all"]), (tc, ["--all"]), (ch, ["--date", "2026-11-22"])):
            mp.setattr(sys, "argv", ["job", *args])
            module.main()
    spark.sql("USE telecom")


def test_toutes_les_variables_sont_declarees():
    brut = open(HQL, encoding="utf-8").read()
    utilisees = set(re.findall(r"\$\{hivevar:(\w+)\}", brut))
    assert utilisees == set(VARS)


def test_14_requetes():
    assert len(statements()) == 15          # USE + Q1..Q14


@pytest.mark.parametrize("i", range(1, 15))
def test_requete_s_execute(spark, tables, i):
    sql = statements()[i]                   # [0] = USE telecom
    spark.sql("USE telecom")
    rows = spark.sql(sql).collect()
    assert rows is not None


def test_resultats_coherents(spark, tables):
    spark.sql("USE telecom")
    s = statements()
    q1 = spark.sql(s[1]).collect()
    assert sum(r.nb_appels for r in q1) == 12                      # 12 CDR le 18/11 dans le jeu de test
    q11 = spark.sql(s[11]).collect()
    assert sum(r.nb_clients for r in q11) == 4
    assert round(sum(r.part_pct for r in q11), 0) == 100
    q6 = spark.sql(s[6]).collect()
    assert {r.type_usage for r in q6} == {"VOICE", "DATA"}

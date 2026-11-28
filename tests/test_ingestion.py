"""job_cdr_ingestion : règles de qualité (parse_and_validate) et écriture valides / rejetés (process_batch)."""
import json

import job_cdr_ingestion as ing

VALID = {"call_id": "a1", "caller_msisdn": "0612345678", "callee_msisdn": "0712345678",
         "call_start": "2026-11-20 10:15:00", "duration_sec": 120, "cell_id": "CELL_MEK_001",
         "call_type": "VOICE", "status": "SUCCESS", "data_mb": 0.0}


def _reasons(spark, records):
    lines = [r if isinstance(r, str) else json.dumps(r) for r in records]
    df = spark.createDataFrame([(x,) for x in lines], ["value"])
    return {row.call_id: row.reject_reason for row in ing.parse_and_validate(df).collect()}


def _with(**kw):
    d = dict(VALID)
    d.update(kw)
    return d


def test_appel_valide_sans_motif(spark):
    assert _reasons(spark, [VALID]) == {"a1": None}


def test_chaque_regle_de_rejet(spark):
    cas = {
        "caller_manquant": _with(call_id="c1", caller_msisdn=None),
        "caller_format_invalide": _with(call_id="c2", caller_msisdn="0512345678"),
        "callee_invalide": _with(call_id="c3", callee_msisdn="12345"),
        "date_invalide": _with(call_id="c4", call_start="pas une date"),
        "duree_hors_limites": _with(call_id="c5", duration_sec=-1),
        "data_hors_limites": _with(call_id="c6", data_mb=15000.0),
        "type_invalide": _with(call_id="c7", call_type="FAX"),
        "statut_invalide": _with(call_id="c8", status="PENDING"),
        "cellule_manquante": _with(call_id="c9", cell_id=None),
    }
    res = _reasons(spark, list(cas.values()))
    for attendu, rec in cas.items():
        assert res[rec["call_id"]] == attendu


def test_duree_limite_haute(spark):
    res = _reasons(spark, [_with(call_id="h1", duration_sec=14400), _with(call_id="h2", duration_sec=14401)])
    assert res["h1"] is None and res["h2"] == "duree_hors_limites"


def test_json_invalide(spark):
    df = spark.createDataFrame([("{pas du json",)], ["value"])
    row = ing.parse_and_validate(df).first()
    assert row.reject_reason == "json_invalide_ou_call_id_manquant"
    assert row.raw_json == "{pas du json"


def test_process_batch_ecrit_valides_et_rejetes(spark, tmp_path, monkeypatch):
    monkeypatch.setattr(ing, "RAW_PATH", str(tmp_path / "raw"))
    monkeypatch.setattr(ing, "REJECTED_PATH", str(tmp_path / "rejected"))
    msgs = [VALID, VALID,                                     # doublon exact -> 1 seul écrit
            _with(call_id="a2", call_start="2026-11-21 08:00:00"),
            _with(call_id="bad", caller_msisdn=None)]
    df = spark.createDataFrame([(json.dumps(m),) for m in msgs], ["value"])
    ing.process_batch(df, 0)

    raw = spark.read.parquet(str(tmp_path / "raw"))
    assert raw.count() == 2
    # Spark relit les dossiers year=/month=/day= en entiers (inférence de partition)
    assert {(int(r.year), int(r.month), int(r.day)) for r in raw.collect()} == {(2026, 11, 20), (2026, 11, 21)}
    assert sorted(p.name for p in (tmp_path / "raw" / "year=2026" / "month=11").iterdir()) == ["day=20", "day=21"]
    assert spark.read.parquet(str(tmp_path / "rejected")).count() == 1


def test_process_batch_vide_n_ecrit_rien(spark, tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(ing, "RAW_PATH", str(tmp_path / "raw"))
    monkeypatch.setattr(ing, "REJECTED_PATH", str(tmp_path / "rejected"))
    empty = spark.createDataFrame([], "value string")
    ing.process_batch(empty, 7)
    assert "aucun nouveau message" in capsys.readouterr().out
    assert not (tmp_path / "raw").exists()

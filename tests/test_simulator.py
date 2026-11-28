"""cdr_simulator : parc de clients stable, CDR valides, CDR volontairement corrompus."""
import json
import random
import re
import sys
from datetime import datetime, timezone

import pytest

import cdr_simulator as sim

MSISDN = re.compile(r"^0[67][0-9]{8}$")


def test_parc_clients_stable_et_valide():
    assert len(sim.CUSTOMERS) == sim.N_CLIENTS == 7043
    assert len(set(sim.CUSTOMERS)) == 7043
    assert all(MSISDN.match(c) for c in sim.CUSTOMERS)
    assert sim.CUSTOMERS == sim._build_customers()           # même liste à chaque exécution (graine fixe)


def test_500_cellules():
    assert len(sim.CELLS) == 500 and sim.CELLS[0] == "CELL_MEK_001"


def test_cdr_valide_respecte_le_contrat():
    rng = random.Random(1)
    ts = datetime(2026, 11, 20, 10, 0, 0)
    for _ in range(300):
        rec, dirty = sim.make_cdr(rng, ts)
        assert dirty is False
        assert rec["caller_msisdn"] in sim.CUSTOMERS and MSISDN.match(rec["callee_msisdn"])
        assert rec["caller_msisdn"] != rec["callee_msisdn"]
        assert rec["call_type"] in sim.TYPES and rec["status"] in sim.STATUSES
        assert 0 <= rec["duration_sec"] <= 14400 and 0 <= rec["data_mb"] <= 10000
        assert rec["call_start"] == "2026-11-20 10:00:00"
        if rec["call_type"] == "SMS" or rec["status"] == "FAILED":
            assert rec["duration_sec"] == 0
        if rec["call_type"] != "DATA" or rec["status"] == "FAILED":
            assert rec["data_mb"] == 0.0


def test_cdr_corrompus_a_taux_100():
    rng = random.Random(2)
    ts = datetime(2026, 11, 20, 10, 0, 0)
    for _ in range(200):
        rec, dirty = sim.make_cdr(rng, ts, dirty_rate=1.0)
        assert dirty is True
        invalide = (rec["caller_msisdn"] is None or not MSISDN.match(rec["caller_msisdn"])
                    or rec["duration_sec"] in (-1, 20000) or rec["data_mb"] == 15000.0)
        assert invalide


def test_cellule_chaude_concentre_les_echecs():
    rng = random.Random(3)
    ts = datetime(2026, 11, 20, 10, 0, 0)
    hot = "CELL_TNG_001"
    recs = [sim.make_cdr(rng, ts, hot_cell=hot, hot_share=1.0)[0] for _ in range(500)]
    assert all(r["cell_id"] == hot for r in recs)
    taux = sum(r["status"] == "FAILED" for r in recs) / 500
    assert 0.2 < taux < 0.4                                   # ~30 % attendu


def test_dry_run_et_fichier(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(sys, "argv", ["x", "--dry-run", "--count", "3", "--seed", "1", "--dirty-rate", "0"])
    assert sim.main() == 0
    lignes = [ln for ln in capsys.readouterr().out.splitlines() if ln.startswith("{")]
    assert len(lignes) == 3 and all(json.loads(ln)["call_id"] for ln in lignes)

    out = tmp_path / "cdr.jsonl"
    monkeypatch.setattr(sys, "argv", ["x", "--backfill-days", "5", "--count", "50", "--seed", "1",
                                      "--output-file", str(out)])
    assert sim.main() == 0
    recs = [json.loads(ln) for ln in out.read_text().splitlines()]
    assert len(recs) == 50
    assert all(r["call_start"][:10] < datetime.now(timezone.utc).strftime("%Y-%m-%d") for r in recs)


def test_seed_reproductible(tmp_path, monkeypatch):
    sorties = []
    for i in range(2):
        out = tmp_path / f"{i}.jsonl"
        monkeypatch.setattr(sys, "argv", ["x", "--backfill-days", "3", "--count", "20", "--seed", "9",
                                          "--output-file", str(out)])
        sim.main()
        sorties.append([json.loads(ln)["call_id"] for ln in out.read_text().splitlines()])
    assert sorties[0] == sorties[1]


def test_backfill_exige_un_count(monkeypatch):
    monkeypatch.setattr(sys, "argv", ["x", "--backfill-days", "5"])
    with pytest.raises(SystemExit):
        sim.parse_args()


def test_kafka_indisponible_retourne_1(monkeypatch):
    monkeypatch.setattr(sys, "argv", ["x", "--count", "1", "--bootstrap", "127.0.0.1:1"])
    monkeypatch.setattr(sim, "KafkaSender", lambda *a, **k: (_ for _ in ()).throw(RuntimeError("pas de broker")))
    assert sim.main() == 1

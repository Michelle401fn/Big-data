#!/usr/bin/env python3
"""
Simulateur de CDR (Call Detail Records) pour TelecomBDA.

Fabrique de faux appels télécom et les envoie dans Kafka (topic cdr-events).

Deux modes :
  - temps réel (par défaut) : appels datés "maintenant", à --rate messages/minute
  - historique              : --backfill-days N --count M
                              M appels répartis sur les N derniers jours complets

Exemples :
  python cdr_simulator.py --dry-run --count 5            # affiche 5 appels, sans Kafka
  python cdr_simulator.py --duration 30                  # 30 s de flux vers Kafka
  python cdr_simulator.py --anomalies                    # flux avec pannes simulées
  python cdr_simulator.py --backfill-days 30 --count 1000000
  python cdr_simulator.py --backfill-days 30 --count 5000000 --output-file /tmp/cdr.jsonl

Dans le conteneur Spark, KAFKA_BOOTSTRAP vaut déjà kafka:29092.
Depuis la machine hôte, utiliser --bootstrap localhost:9092.
"""
import argparse
import itertools
import json
import math
import os
import random
import sys
import time
import uuid
from datetime import datetime, timedelta, timezone

# --------------------------------------------------------------------------- #
# Univers simulé
# --------------------------------------------------------------------------- #
CITIES = ["MEK", "CAS", "RAB", "FES", "MAR", "TNG", "AGA", "OUJ", "KEN", "TET"]
CELLS = [f"CELL_{c}_{i:03d}" for c in CITIES for i in range(1, 51)]  # 500 cellules

# Poids fixes par cellule (certaines cellules sont plus chargées que d'autres)
_w = random.Random(7)
CELL_CUM = list(itertools.accumulate(_w.uniform(0.5, 1.5) for _ in CELLS))

# Parc de clients stable d'une exécution à l'autre (7 043 = taille du dataset churn)
N_CLIENTS = 7043


def _build_customers():
    rng = random.Random(42)
    numbers = set()
    while len(numbers) < N_CLIENTS:
        numbers.add(rng.choice(("06", "07")) + f"{rng.randrange(10 ** 8):08d}")
    return sorted(numbers)  # trié : ordre identique à chaque exécution


CUSTOMERS = _build_customers()

TYPES = ["VOICE", "DATA", "SMS"]
TYPE_CUM = list(itertools.accumulate([0.60, 0.30, 0.10]))

STATUSES = ["SUCCESS", "FAILED", "DROPPED"]
STATUS_NORMAL = list(itertools.accumulate([0.92, 0.05, 0.03]))  # 5 % d'échecs
STATUS_HOT = list(itertools.accumulate([0.60, 0.30, 0.10]))     # 30 % d'échecs (> 15 %)

# Poids par heure de la journée (pics 9-12 h et 18-22 h) pour le mode historique
HOUR_CUM = list(itertools.accumulate(
    [1, 1, 1, 1, 1, 2, 4, 7, 9, 10, 10, 9, 8, 8, 8, 8, 8, 9, 10, 10, 9, 7, 4, 2]))


def new_msisdn(rng):
    return rng.choice(("06", "07")) + f"{rng.randrange(10 ** 8):08d}"


def make_cdr(rng, ts, hot_cell=None, hot_share=0.10, dirty_rate=0.0):
    """Fabrique un CDR. Retourne (dictionnaire, est_corrompu)."""
    call_type = rng.choices(TYPES, cum_weights=TYPE_CUM)[0]
    caller = rng.choice(CUSTOMERS)
    callee = rng.choice(CUSTOMERS) if rng.random() < 0.7 else new_msisdn(rng)
    if callee == caller:
        callee = new_msisdn(rng)

    if hot_cell and rng.random() < hot_share:
        cell = hot_cell
    else:
        cell = rng.choices(CELLS, cum_weights=CELL_CUM)[0]
    weights = STATUS_HOT if (hot_cell and cell == hot_cell) else STATUS_NORMAL
    status = rng.choices(STATUSES, cum_weights=weights)[0]

    if call_type == "SMS":
        duration = 0
    elif call_type == "VOICE":
        duration = max(1, min(int(rng.lognormvariate(math.log(110), 0.9)), 14400))
    else:  # DATA : durée de session
        duration = max(1, min(int(rng.lognormvariate(math.log(300), 1.0)), 14400))
    if status == "FAILED":
        duration = 0
    elif status == "DROPPED" and duration:
        duration = max(1, int(duration * rng.uniform(0.1, 0.6)))

    data_mb = 0.0
    if call_type == "DATA" and status != "FAILED":
        data_mb = round(min(rng.lognormvariate(math.log(25), 1.2), 10000.0), 1)

    rec = {
        "call_id": str(uuid.UUID(int=rng.getrandbits(128), version=4)),
        "caller_msisdn": caller,
        "callee_msisdn": callee,
        "call_start": ts.strftime("%Y-%m-%d %H:%M:%S"),
        "duration_sec": duration,
        "cell_id": cell,
        "call_type": call_type,
        "status": status,
        "data_mb": data_mb,
    }

    dirty = False
    if dirty_rate and rng.random() < dirty_rate:
        dirty = True
        kind = rng.randrange(4)
        if kind == 0:
            rec["caller_msisdn"] = None                       # valeur manquante
        elif kind == 1:
            rec["caller_msisdn"] = "05" + caller[2:]          # format MSISDN invalide
        elif kind == 2:
            rec["duration_sec"] = rng.choice((-1, 20000))     # durée hors 0..14400
        else:
            rec["data_mb"] = 15000.0                          # conso hors 0..10000
    return rec, dirty


# --------------------------------------------------------------------------- #
# Destinations
# --------------------------------------------------------------------------- #
class DryRunSender:
    def send(self, rec):
        print(json.dumps(rec, ensure_ascii=False))

    def close(self):
        pass


class FileSender:
    def __init__(self, path):
        self.f = open(path, "w", encoding="utf-8")

    def send(self, rec):
        self.f.write(json.dumps(rec, ensure_ascii=False) + "\n")

    def close(self):
        self.f.close()


class KafkaSender:
    def __init__(self, bootstrap, topic):
        from kafka import KafkaProducer  # présent dans l'image Spark
        self.topic = topic
        self.errors = 0
        self.producer = KafkaProducer(
            bootstrap_servers=bootstrap.split(","),
            acks=1,
            retries=5,
            linger_ms=20,
            batch_size=65536,
            key_serializer=lambda k: k.encode("utf-8"),
            value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
        )

    def _on_error(self, exc):
        self.errors += 1
        if self.errors <= 3:
            log(f"ERREUR d'envoi Kafka : {exc!r}")

    def send(self, rec):
        # clé = cellule : tous les appels d'une cellule vont dans la même partition
        self.producer.send(self.topic, key=rec["cell_id"], value=rec).add_errback(self._on_error)

    def close(self):
        self.producer.flush()
        self.producer.close()


# --------------------------------------------------------------------------- #
# Boucles de génération
# --------------------------------------------------------------------------- #
class Stats:
    def __init__(self):
        self.sent = 0
        self.dirty = 0
        self.start = time.perf_counter()


def log(msg):
    print(f"[{datetime.now().strftime('%H:%M:%S')}] {msg}", flush=True)


def run_stream(args, rng, sender, stats):
    per_tick = args.rate / 60.0 * 0.1       # messages à produire toutes les 100 ms
    tick = 0.1
    carry = 0.0
    start = time.perf_counter()
    next_tick = start
    last_report, last_sent = start, 0
    hot, anomaly_until = None, 0.0
    next_anomaly = start + args.anomaly_every

    while True:
        t = time.perf_counter()
        if args.duration and t - start >= args.duration:
            break
        if args.count and stats.sent >= args.count:
            break

        if args.anomalies:
            if hot is None and t >= next_anomaly:
                hot = rng.choice(CELLS)
                anomaly_until = t + args.anomaly_duration
                log(f"ANOMALIE début : {hot} surchargée "
                    f"(~{int(args.rate * args.hot_share)} appels/min, 30 % d'échecs)")
            elif hot is not None and t >= anomaly_until:
                log(f"ANOMALIE fin   : {hot}")
                hot = None
                next_anomaly = t + args.anomaly_every

        carry += per_tick
        n = int(carry)
        carry -= n
        if args.count:
            n = min(n, args.count - stats.sent)
        now = datetime.now(timezone.utc)
        for _ in range(n):
            rec, dirty = make_cdr(rng, now, hot, args.hot_share, args.dirty_rate)
            sender.send(rec)
            stats.sent += 1
            stats.dirty += dirty

        if t - last_report >= 10:
            rate = (stats.sent - last_sent) / (t - last_report) * 60
            log(f"{stats.sent} messages envoyés | débit réel ~{rate:.0f}/min")
            last_report, last_sent = t, stats.sent

        next_tick += tick
        delay = next_tick - time.perf_counter()
        if delay > 0:
            time.sleep(delay)
        else:
            next_tick = time.perf_counter()  # en retard : on ne rattrape pas


def run_backfill(args, rng, sender, stats):
    today = datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)
    for i in range(args.count):
        day = today - timedelta(days=1 + rng.randrange(args.backfill_days))
        hour = rng.choices(range(24), cum_weights=HOUR_CUM)[0]
        ts = day.replace(hour=hour, minute=rng.randrange(60), second=rng.randrange(60))
        rec, dirty = make_cdr(rng, ts, None, 0.0, args.dirty_rate)
        sender.send(rec)
        stats.sent += 1
        stats.dirty += dirty
        if (i + 1) % 100000 == 0:
            log(f"{i + 1} / {args.count} CDR générés")


# --------------------------------------------------------------------------- #
# Programme principal
# --------------------------------------------------------------------------- #
def parse_args():
    p = argparse.ArgumentParser(description="Simulateur de CDR télécom -> Kafka")
    p.add_argument("--topic", default="cdr-events")
    p.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP", "localhost:9092"))
    p.add_argument("--rate", type=float, default=10000, help="messages/minute (temps réel)")
    p.add_argument("--duration", type=float, default=0, help="durée en secondes (0 = infini)")
    p.add_argument("--count", type=int, default=0, help="nombre total de messages (0 = illimité)")
    p.add_argument("--backfill-days", type=int, default=0, help="mode historique sur N jours")
    p.add_argument("--anomalies", action="store_true", help="injecte des pannes (cellule surchargée)")
    p.add_argument("--anomaly-every", type=float, default=300, help="secondes entre deux anomalies")
    p.add_argument("--anomaly-duration", type=float, default=60, help="durée d'une anomalie (s)")
    p.add_argument("--hot-share", type=float, default=0.10, help="part du trafic sur la cellule en anomalie")
    p.add_argument("--dirty-rate", type=float, default=0.01, help="part de CDR volontairement invalides")
    p.add_argument("--seed", type=int, default=None, help="graine aléatoire (reproductibilité)")
    p.add_argument("--dry-run", action="store_true", help="affiche les CDR au lieu de les envoyer")
    p.add_argument("--output-file", default=None, help="écrit en JSON lignes au lieu de Kafka")
    args = p.parse_args()
    if args.backfill_days and args.count <= 0:
        p.error("--backfill-days nécessite --count > 0")
    return args


def main():
    args = parse_args()
    rng = random.Random(args.seed)
    stats = Stats()

    if args.dry_run:
        sender = DryRunSender()
    elif args.output_file:
        sender = FileSender(args.output_file)
    else:
        try:
            sender = KafkaSender(args.bootstrap, args.topic)
        except Exception as exc:  # NoBrokersAvailable, bibliothèque absente...
            log(f"Impossible de se connecter à Kafka sur {args.bootstrap} : {exc!r}")
            log("Dans un conteneur : kafka:29092 | depuis l'hôte : localhost:9092 (--bootstrap)")
            return 1
        log(f"Connecté à Kafka ({args.bootstrap}), topic « {args.topic} »")

    try:
        if args.backfill_days:
            run_backfill(args, rng, sender, stats)
        else:
            run_stream(args, rng, sender, stats)
    except KeyboardInterrupt:
        log("Arrêt demandé (Ctrl+C)")
    finally:
        sender.close()
        elapsed = max(time.perf_counter() - stats.start, 1e-9)
        errors = getattr(sender, "errors", 0)
        log(f"Terminé : {stats.sent} CDR en {elapsed:.1f} s "
            f"(~{stats.sent / elapsed * 60:.0f}/min), dont {stats.dirty} invalides volontaires, "
            f"{errors} erreur(s) d'envoi")
    return 0


if __name__ == "__main__":
    sys.exit(main())

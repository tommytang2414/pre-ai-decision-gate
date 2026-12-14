"""Route timestamped service checks to local handling or review."""
import argparse
import json
import re
import sqlite3
import time
from pathlib import Path


def identifier(value):
    if not isinstance(value, str) or not re.fullmatch(r"[a-z0-9][a-z0-9_-]{0,63}", value):
        raise ValueError("Expected a short lowercase ID")
    return value


def validate(sample):
    fields = {"id", "stream", "observed", "healthy", "latency_ms"}
    if not isinstance(sample, dict) or set(sample) != fields:
        raise ValueError("Expected exactly id, stream, observed, healthy, latency_ms")
    identifier(sample["id"])
    identifier(sample["stream"])
    if type(sample["healthy"]) is not bool:
        raise ValueError("healthy must be a boolean")
    for key in ("observed", "latency_ms"):
        if type(sample[key]) is not int or not 0 <= sample[key] <= 2**63 - 1:
            raise ValueError(f"{key} must be a nonnegative integer")


class Parser(argparse.ArgumentParser):
    def error(self, message):
        self.exit(1, f"{self.prog}: {message}\n")


class Gate:
    """One SQLite file can track multiple independent streams."""

    def __init__(self, database=":memory:", *, limit_ms=1000, max_age=300, interval=86400):
        if any(type(v) is not int or v <= 0 for v in (limit_ms, max_age, interval)):
            raise ValueError("Thresholds must be positive integers")
        self.limit_ms = limit_ms
        self.max_age = max_age
        self.interval = interval
        self.db = sqlite3.connect(database, timeout=10)
        self.db.execute("""CREATE TABLE IF NOT EXISTS samples (
            stream TEXT, id TEXT, observed INTEGER, body TEXT, reasons TEXT,
            reviewed INTEGER, PRIMARY KEY(stream,id), UNIQUE(stream,observed))""")

    def check(self, sample, *, now=None):
        validate(sample)
        now = int(time.time()) if now is None else now
        stream, key, stamp = sample["stream"], sample["id"], sample["observed"]
        body = json.dumps(sample, sort_keys=True)
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            previous = self.db.execute(
                "SELECT body FROM samples WHERE stream=? AND id=?", (stream, key)
            ).fetchone()
            if previous:
                if previous[0] != body:
                    raise ValueError("Sample ID reused with different content")
                if stamp > now or now - stamp > self.max_age:
                    raise ValueError("Expired retry. Submit a fresh observation")
                return self._receipt(stream, key, duplicate=True)
            latest, reviewed = self.db.execute(
                "SELECT MAX(observed), MAX(reviewed) FROM samples WHERE stream=?", (stream,)
            ).fetchone()
            if latest is not None and stamp <= latest:
                raise ValueError("Out-of-order observation")
            if stamp > now or (reviewed is not None and now < reviewed):
                raise ValueError("Clock mismatch")

            reasons = []
            if latest is None:
                reasons.append("first_sample")
            if now - stamp > self.max_age:
                reasons.append("stale")
            if not sample["healthy"]:
                reasons.append("unhealthy")
            if sample["latency_ms"] >= self.limit_ms:
                reasons.append("slow")
            if reviewed is not None and now - reviewed >= self.interval:
                reasons.append("periodic_review")
            self.db.execute(
                "INSERT INTO samples(stream,id,observed,body,reasons) VALUES (?,?,?,?,?)",
                (stream, key, stamp, body, json.dumps(reasons)),
            )
            return self._receipt(stream, key, duplicate=False)

    def _receipt(self, stream, key, duplicate):
        pending = self.pending(stream)
        return {"stream": stream, "id": key, "duplicate": duplicate,
                "decision": "review" if pending else "quiet", "pending": pending}

    def pending(self, stream):
        rows = self.db.execute(
            """SELECT id, reasons FROM samples
               WHERE stream=? AND reviewed IS NULL AND reasons != '[]' ORDER BY observed""",
            (identifier(stream),),
        )
        return [{"id": key, "reasons": json.loads(reasons)} for key, reasons in rows]

    def ack(self, stream, key, *, now=None):
        """Acknowledge one reviewed sample. Concurrent alerts stay pending."""
        now = int(time.time()) if now is None else now
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            row = self.db.execute(
                "SELECT observed, reviewed, reasons FROM samples WHERE stream=? AND id=?",
                (identifier(stream), identifier(key)),
            ).fetchone()
            if row is None or row[2] == "[]":
                raise ValueError("Unknown review")
            if now < row[0]:
                raise ValueError("Review predates observation")
            if row[1] is None:
                self.db.execute("UPDATE samples SET reviewed=? WHERE stream=? AND id=?", (now, stream, key))
            return self.pending(stream)


def replay(samples):
    """Simulate immediate reviews using observation time as the clock."""
    gate = Gate()
    count = reviews = 0
    for sample in samples:
        validate(sample)
        result = gate.check(sample, now=sample["observed"])
        if result["duplicate"]:
            raise ValueError("Replay requires unique observations")
        count += 1
        if result["decision"] == "review":
            reviews += 1
            gate.ack(sample["stream"], sample["id"], now=sample["observed"])
    if not count:
        raise ValueError("No samples supplied")
    gate.db.close()
    return {"samples": count, "reviews": reviews, "quiet": count - reviews}


def main():
    parser = Parser(description=__doc__)
    parser.add_argument("--db", default="gate.sqlite")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("demo")
    for name in ("check", "replay"):
        commands.add_parser(name).add_argument("file", type=Path)
    commands.add_parser("pending").add_argument("stream")
    ack = commands.add_parser("ack")
    ack.add_argument("stream")
    ack.add_argument("id")
    args = parser.parse_args()
    try:
        if args.command in ("demo", "replay"):
            path = Path(__file__).with_name("example.jsonl") if args.command == "demo" else args.file
            with path.open(encoding="utf-8") as source:
                result = replay(json.loads(line) for line in source if line.strip())
        else:
            gate = Gate(args.db)
            if args.command == "check":
                result = gate.check(json.loads(args.file.read_text("utf-8")))
                print(json.dumps(result))
                return 2 if result["decision"] == "review" else 0
            if args.command == "ack":
                result = gate.ack(args.stream, args.id)
            else:
                result = gate.pending(args.stream)
        print(json.dumps(result))
        return 0
    except (ValueError, sqlite3.Error, OSError) as error:
        print(json.dumps({"error": str(error)}))
        return 1


if __name__ == "__main__":
    raise SystemExit(main())

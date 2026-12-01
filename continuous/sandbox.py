"""Durable, one-use authorization ledger for the fixed local replay."""

import hashlib
import json
import re
import secrets
import sqlite3
import threading
import time
from contextlib import contextmanager
from pathlib import Path

from sandbox_runner import LocalReplay, ReplayFailure, TERMINAL_JOBS, VARIANTS
from storage import ROOT, read_snapshot, utc_now

ASSETS = {
    "fixtures/inventory.jsonl": "ee9cad70358ce965ee2c2797af4e90224930ae07843d765e4ca0c9d7c052321f",
    "sql/faulty.sql": "78131b5bb7fe6e661846d35408f8014d8386462b950983148e9781ac9c808503",
    "sql/deduplicated.sql": "07dba8cfa3d9baa572af47c4748e7e35350925926241f65c1fccd4fdb246083a",
    "sql/replay-tables.sql": "a414176793b03344b09358819b7702daf4a70d1163c75908ea80513e5fb04c58",
    "compose.yaml": "f0c97b43aed57ca7800636f03542630c92cb65080300a284c593a9248723095e",
}
ACTIVE = ("executing", "reconciling")


class SandboxError(Exception):
    def __init__(self, code, status=409):
        super().__init__(code)
        self.code = code
        self.status = status


def digest(data):
    return hashlib.sha256(data.encode() if isinstance(data, str) else data).hexdigest()


def fingerprint(plan):
    return digest(json.dumps(plan, sort_keys=True, separators=(",", ":")))


def check_assets():
    try:
        if any(digest((ROOT / path).read_bytes()) != expected for path, expected in ASSETS.items()):
            raise SandboxError("allowlisted_assets_changed")
    except OSError as error:
        raise SandboxError("allowlisted_assets_unavailable", 503) from error


def make_plan(snapshot):
    check_assets()
    execution_id = "inventory-p2-" + secrets.token_hex(8)
    topics = {name: {"input": f"{execution_id}-{name}-in", "output": f"{execution_id}-{name}-out"}
              for name in VARIANTS}
    tables = (ROOT / "sql/replay-tables.sql").read_text().replace(
        "SET 'table.dml-sync' = 'true';", "SET 'table.dml-sync' = 'false';")
    sql = {}
    for name, pair in topics.items():
        source = tables + (ROOT / f"sql/{name}.sql").read_text()
        sql[name] = source.replace("@INPUT_TOPIC@", pair["input"]).replace("@OUTPUT_TOPIC@", pair["output"]).replace(
            "inventory_result", pair["output"].replace("-", "_"))
    return {
        "id": "proposal-" + secrets.token_hex(10), "version": 1, "execution_id": execution_id,
        "run_id": snapshot["run_id"], "revision": snapshot["revision"],
        "scope": "local-apache-flink-bounded-replay",
        "topics": topics, "sql": sql, "sql_sha256": {name: digest(text) for name, text in sql.items()},
        "fixture": (ROOT / "fixtures/inventory.jsonl").read_text(),
        "fixture_sha256": ASSETS["fixtures/inventory.jsonl"],
        "expected": {"input_records_per_variant": 4, "faulty": 60, "deduplicated": 90},
        "evidence": {"capture": snapshot["run_id"], "historical_replay": snapshot["bounded_replay"]["run_id"],
                     "duplicate_offsets": snapshot["duplicate_evidence"]},
        "risks": ["Creates four isolated Kafka topics with 24-hour segment-based retention.",
                  "The sink uses at-least-once delivery and exactly-once recovery is unverified."],
        "limitations": ["This local Apache Flink bounded test uses fixture sequence ordering. The continuous capture uses processing time.",
                        "Confluent Cloud SQL compatibility has not been validated."],
    }


class Sandbox:
    def __init__(self, database=None, workdir=None, runner=LocalReplay, clock=time.time):
        self.database = database or ROOT / "runs/sandbox-ledger.sqlite3"
        self.workdir = workdir or ROOT / "runs"
        self.runner = runner
        self.clock = clock
        self.lock = threading.Lock()
        self.running = set()
        with self.transaction() as db:
            db.execute("""CREATE TABLE IF NOT EXISTS plans (
                id TEXT PRIMARY KEY, plan TEXT NOT NULL, digest TEXT NOT NULL,
                state TEXT NOT NULL, review TEXT, authorization TEXT UNIQUE, expires INTEGER,
                key TEXT, stop INTEGER DEFAULT 0, detail TEXT, jobs TEXT DEFAULT '{}',
                started TEXT, completed TEXT, receipt TEXT, events TEXT DEFAULT '[]'
            )""")

    @contextmanager
    def transaction(self):
        db = sqlite3.connect(self.database, timeout=10)
        db.row_factory = sqlite3.Row
        try:
            db.execute("BEGIN IMMEDIATE")
            yield db
            db.commit()
        except BaseException:
            db.rollback()
            raise
        finally:
            db.close()

    @staticmethod
    def read(db, proposal_id):
        row = db.execute("SELECT * FROM plans WHERE id = ?", (proposal_id,)).fetchone()
        if row is None:
            raise SandboxError("proposal_not_found", 404)
        return row

    @staticmethod
    def plan(row):
        plan = json.loads(row["plan"])
        if fingerprint(plan) != row["digest"]:
            raise SandboxError("proposal_modified")
        return plan

    @staticmethod
    def snapshot(run_id, revision):
        snapshot = read_snapshot()
        if not snapshot or (snapshot["run_id"], snapshot["revision"]) != (run_id, revision):
            raise SandboxError("stale_evidence")
        if snapshot["status"] != "verified":
            raise SandboxError("verified_capture_required")
        return snapshot

    @staticmethod
    def append(db, row, state, detail, **columns):
        events = json.loads(row["events"])
        if not events or events[-1]["state"] != state or events[-1]["detail"] != detail:
            events.append({"at": utc_now(), "state": state, "detail": detail})
        fields = {"state": state, "detail": detail, "events": json.dumps(events[-100:]), **columns}
        names = ", ".join(f"{name} = ?" for name in fields)
        db.execute(f"UPDATE plans SET {names} WHERE id = ?", (*fields.values(), row["id"]))

    def public(self, row):
        plan = self.plan(row)
        return {"proposal": plan, "binding": row["digest"], "state": row["state"],
                "review": row["review"] if row["state"] == "awaiting_authorization" else None,
                "authorization": row["authorization"], "expires_at_unix": row["expires"],
                "started_at": row["started"], "completed_at": row["completed"],
                "detail": row["detail"], "jobs": json.loads(row["jobs"]),
                "stop_requested": bool(row["stop"]), "events": json.loads(row["events"]),
                "receipt": json.loads(row["receipt"]) if row["receipt"] else None}

    def get(self, proposal_id):
        with self.transaction() as db:
            return self.public(self.read(db, proposal_id))

    def propose(self, run_id, revision):
        plan = make_plan(self.snapshot(run_id, revision))
        with self.transaction() as db:
            db.execute("INSERT INTO plans(id, plan, digest, state) VALUES (?, ?, ?, 'proposed')",
                       (plan["id"], json.dumps(plan), fingerprint(plan)))
            self.append(db, self.read(db, plan["id"]), "proposed", "Exact SQL and fixture reserved for review.")
        return self.get(plan["id"])

    def review(self, proposal_id, binding):
        with self.transaction() as db:
            row = self.read(db, proposal_id)
            self.check_binding(row, binding)
            if row["state"] == "awaiting_authorization":
                return self.public(row)
            if row["state"] != "proposed":
                raise SandboxError("review_already_completed")
            self.append(db, row, "awaiting_authorization", "Waiting for explicit operator confirmation.",
                        review=secrets.token_urlsafe(24))
        return self.get(proposal_id)

    def check_binding(self, row, binding):
        plan = self.plan(row)
        if not isinstance(binding, str) or not secrets.compare_digest(binding, row["digest"]):
            raise SandboxError("proposal_modified")
        self.snapshot(plan["run_id"], plan["revision"])
        check_assets()
        return plan

    def authorize(self, proposal_id, binding, challenge, confirmed):
        with self.transaction() as db:
            row = self.read(db, proposal_id)
            self.check_binding(row, binding)
            if row["state"] != "awaiting_authorization" or confirmed is not True or not isinstance(challenge, str) or not secrets.compare_digest(challenge, row["review"]):
                raise SandboxError("explicit_review_required")
            self.append(db, row, "authorized", "One-use authorization issued for five minutes.",
                        authorization="auth-" + secrets.token_hex(12), expires=int(self.clock()) + 300, review=None)
        return self.get(proposal_id)

    def execute(self, proposal_id, binding, authorization, key):
        if not isinstance(key, str) or not re.fullmatch(r"[a-zA-Z0-9-]{16,100}", key):
            raise SandboxError("invalid_idempotency_key", 400)
        with self.lock:
            with self.transaction() as db:
                row = self.read(db, proposal_id)
                if not authorization or row["authorization"] != authorization:
                    raise SandboxError("authorization_required", 403)
                if row["key"]:
                    if key == row["key"] and binding == row["digest"]:
                        return self.public(row)
                    raise SandboxError("authorization_consumed")
                plan = self.check_binding(row, binding)
                if row["state"] != "authorized":
                    raise SandboxError("authorization_required", 403)
                if self.clock() >= row["expires"]:
                    raise SandboxError("authorization_expired")
                if db.execute("SELECT 1 FROM plans WHERE state IN (?, ?) LIMIT 1", ACTIVE).fetchone():
                    raise SandboxError("reconciliation_required")
                self.append(db, row, "executing", "Authorization consumed. Checking local Kafka and Flink.",
                            key=key, started=utc_now())
            self.running.add(proposal_id)
            threading.Thread(target=self.worker, args=(proposal_id, plan), daemon=True).start()
        return self.get(proposal_id)

    def update(self, proposal_id, state, detail, jobs=None, **columns):
        with self.transaction() as db:
            row = self.read(db, proposal_id)
            if jobs is not None:
                columns["jobs"] = json.dumps({key: {"id": job["jid"], "state": job["state"]} for key, job in jobs.items()})
            self.append(db, row, state, detail, **columns)

    def finish(self, proposal_id, verified):
        self.update(proposal_id, "verified", "Kafka input counts, actual output balances and Flink IDs passed verification.",
                    completed=utc_now(), receipt=json.dumps(verified))

    def worker(self, proposal_id, plan):
        try:
            check_assets()
            result = self.runner().run(plan, self.workdir / plan["execution_id"],
                                       lambda state, detail, jobs: self.update(proposal_id, state, detail, jobs),
                                       lambda: self.get(proposal_id)["stop_requested"])
            self.finish(proposal_id, result)
        except ReplayFailure as error:
            self.update(proposal_id, error.state, str(error), completed=None if error.state == "reconciling" else utc_now())
        except (OSError, ValueError, KeyError, SandboxError):
            self.update(proposal_id, "reconciling", "Execution outcome is uncertain. Reconcile reserved resources before starting another replay.")
        finally:
            with self.lock:
                self.running.discard(proposal_id)

    def stop(self, proposal_id):
        with self.lock, self.transaction() as db:
            row = self.read(db, proposal_id)
            if row["state"] != "executing" or proposal_id not in self.running:
                raise SandboxError("stop_unavailable")
            self.append(db, row, "executing", "Stop requested. Waiting for a safe boundary or confirmed Flink cancellation.", stop=1)
        return self.get(proposal_id)

    def reconcile(self, proposal_id):
        with self.lock:
            status = self.get(proposal_id)
            if status["state"] not in ACTIVE or proposal_id in self.running:
                raise SandboxError("reconciliation_unavailable")
            plan = status["proposal"]
            try:
                jobs = self.runner().jobs(plan)
                if any(job["state"] not in TERMINAL_JOBS for job in jobs.values()) or set(jobs) != set(VARIANTS):
                    self.update(proposal_id, "reconciling", "Reserved jobs lack confirmed terminal evidence. New execution remains blocked.", jobs)
                    return self.get(proposal_id)
                if any(job["state"] != "FINISHED" for job in jobs.values()):
                    self.update(proposal_id, "execution_failed", "Flink reported a non-success terminal state.", jobs, completed=utc_now())
                else:
                    directory = self.workdir / plan["execution_id"]
                    self.finish(proposal_id, LocalReplay.verify(plan, directory))
            except ReplayFailure as error:
                state = "verification_failed" if error.state == "verification_failed" else "reconciling"
                self.update(proposal_id, state, str(error), completed=utc_now() if state == "verification_failed" else None)
            except (OSError, ValueError, KeyError):
                self.update(proposal_id, "reconciling", "Reserved jobs or Kafka evidence remain unavailable.")
        return self.get(proposal_id)

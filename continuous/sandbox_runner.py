"""Fixed local replay operation using the existing Kafka/Flink stack and verifier."""

import json
import os
import subprocess
import sys
import time
from pathlib import Path

from storage import ROOT

VARIANTS = ("faulty", "deduplicated")
TERMINAL_JOBS = {"FINISHED", "FAILED", "CANCELED"}


class ReplayFailure(Exception):
    def __init__(self, state, message):
        super().__init__(message)
        self.state = state


def invoke(args, data=None, timeout=25, env=None):
    try:
        result = subprocess.run(args, cwd=ROOT, input=data, capture_output=True, text=True, timeout=timeout, env=env)
        if result.returncode:
            raise OSError(result.stderr.strip()[-600:] or "command exited unsuccessfully")
        return result.stdout
    except subprocess.TimeoutExpired as error:
        raise OSError("local command timed out") from error


class LocalReplay:
    def __init__(self):
        # Resolve the authorized local daemon explicitly and remove Docker/Compose overrides.
        self.env = {k: v for k, v in os.environ.items() if not k.startswith(("DOCKER_", "COMPOSE_"))}
        try:
            host = invoke(["docker", "context", "inspect", "desktop-linux", "--format", "{{.Endpoints.docker.Host}}"],
                          env=self.env).strip()
            if not host.startswith("unix://"):
                raise OSError("expected a local Unix socket")
            self.command = ["docker", "--host", host, "compose", "-p", "confluent-trust",
                            "-f", str(ROOT / "compose.yaml")]
        except OSError as error:
            raise ReplayFailure("execution_failed", "Local Docker Desktop context unavailable.") from error

    def compose(self, *args, data=None, timeout=25):
        return invoke([*self.command, "exec", "-T", *args], data, timeout, self.env)

    def kafka(self, command, *args, data=None):
        return self.compose("kafka", f"/opt/kafka/bin/kafka-{command}.sh",
                            "--bootstrap-server", "kafka:9092", *args, data=data, timeout=45)

    def flink(self, path, *args):
        return self.compose("jobmanager", "curl", "-fsS", "-m", "8", *args, "http://localhost:8081" + path)

    def preflight(self, plan):
        try:
            topics = set(self.kafka("topics", "--list").splitlines())
            if any(topic in topics for pair in plan["topics"].values() for topic in pair.values()):
                raise ReplayFailure("execution_failed", "One or more reserved topics already exist. Reconcile before retrying.")
            overview = json.loads(self.flink("/overview"))
            if overview.get("slots-available", 0) < 1:
                raise ReplayFailure("execution_failed", "Flink has no available task slots.")
        except (OSError, ValueError) as error:
            raise ReplayFailure("execution_failed", "Kafka or Flink preflight unavailable. Start the existing local Compose services.") from error

    def jobs(self, plan):
        names = {key: "insert-into_default_catalog.default_database." + pair["output"].replace("-", "_")
                 for key, pair in plan["topics"].items()}
        all_jobs = json.loads(self.flink("/jobs/overview"))["jobs"]
        result = {}
        for key, name in names.items():
            matches = [job for job in all_jobs if job["name"] == name]
            if len(matches) > 1:
                raise OSError("Multiple Flink jobs matched a reserved name")
            if matches:
                result[key] = matches[0]
        return result

    def capture(self, topic, count):
        return self.kafka("console-consumer", "--topic", topic, "--partition", "0", "--offset", "earliest",
                          "--max-messages", str(count), "--timeout-ms", "30000",
                          "--formatter-property", "print.partition=true", "--formatter-property", "print.offset=true")

    def run(self, plan, directory, update, stopped):
        self.preflight(plan)
        directory.mkdir(parents=True, exist_ok=False)
        (directory / "fixtures").mkdir()
        (directory / "fixtures/inventory.jsonl").write_text(plan["fixture"])
        (directory / "proposal.json").write_text(json.dumps(plan, indent=2) + "\n")
        jobs = {}
        for variant in VARIANTS:
            if stopped():
                raise ReplayFailure("stopped", "Stopped before submitting another Flink job.")
            topics = plan["topics"][variant]
            for topic in topics.values():
                self.kafka("topics", "--create", "--topic", topic, "--partitions", "1", "--replication-factor", "1",
                           "--config", "retention.ms=86400000")
            self.kafka("console-producer", "--topic", topics["input"], "--command-property", "acks=all", data=plan["fixture"])
            (directory / f"{variant}-input.tsv").write_text(self.capture(topics["input"], 4))
            (directory / f"{variant}-input-offsets.txt").write_text(self.kafka("get-offsets", "--topic", topics["input"], "--time", "latest"))
            sql = plan["sql"][variant]
            (directory / f"{variant}.sql").write_text(sql)
            if stopped():
                raise ReplayFailure("stopped", "Stopped before submitting another Flink job. Isolated input records were retained.")
            update("executing", f"Submitting {variant} Flink job.", jobs)
            # Once submission starts, any transport failure is ambiguous until the reserved job name is reconciled.
            try:
                log = self.compose("jobmanager", "/opt/flink/bin/sql-client.sh", "-f", "/dev/stdin", data=sql, timeout=65)
                (directory / f"{variant}-flink.log").write_text(log)
                deadline = time.monotonic() + 90
                cancel_sent = False
                while time.monotonic() < deadline:
                    jobs = self.jobs(plan)
                    job = jobs.get(variant)
                    if job and job["state"] == "FINISHED":
                        break
                    if job and job["state"] in TERMINAL_JOBS:
                        if job["state"] == "CANCELED" and stopped():
                            raise ReplayFailure("stopped", "Flink confirmed cancellation.")
                        raise ReplayFailure("execution_failed", f"Flink reported {job['state']}.")
                    if job and stopped() and not cancel_sent:
                        self.flink(f"/jobs/{job['jid']}?mode=cancel", "-X", "PATCH")
                        cancel_sent = True
                    update("executing", f"{variant}: {job['state'] if job else 'awaiting Flink job registration'}.", jobs)
                    time.sleep(0.7)
                else:
                    raise ReplayFailure("reconciling", "Flink did not reach a confirmed terminal state. Reconcile before another replay.")
            except (OSError, ValueError, KeyError) as error:
                raise ReplayFailure("reconciling", "Flink submission or status is uncertain. Reconcile the reserved job names.") from error
            (directory / f"{variant}-flink-jobs.json").write_text(json.dumps({"jobs": [jobs[variant]]}) + "\n")
            update("executing", f"{variant} Flink job finished. Reading Kafka output.", jobs)
            try:
                (directory / f"{variant}-output.tsv").write_text(self.capture(topics["output"], 1))
                (directory / f"{variant}-output-offsets.txt").write_text(self.kafka("get-offsets", "--topic", topics["output"], "--time", "latest"))
            except OSError as error:
                raise ReplayFailure("verification_failed", "Flink finished, but Kafka output could not be verified.") from error
        update("reconciling", "Checking Kafka counts, balances and captured Flink job IDs.", jobs)
        return self.verify(plan, directory)

    @staticmethod
    def verify(plan, directory):
        checked = subprocess.run([sys.executable, "-B", str(ROOT / "scripts/verify.py"), str(directory),
                                  plan["execution_id"]], cwd=directory, capture_output=True, text=True, timeout=20)
        (directory / "verifier.log").write_text(checked.stdout + checked.stderr)
        if checked.returncode:
            raise ReplayFailure("verification_failed", "Captured records did not satisfy the bounded replay verifier.")
        receipt = json.loads((directory / "verification.json").read_text())
        if receipt["fixture_sha256"] != plan["fixture_sha256"] or any(
            receipt["variants"][name]["sql_sha256"] != plan["sql_sha256"][name] for name in VARIANTS
        ):
            raise ReplayFailure("verification_failed", "Executed SQL or fixture hashes differ from the approved proposal.")
        return receipt

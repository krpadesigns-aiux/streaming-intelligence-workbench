"""Run a finite verification session against two unbounded Flink SQL jobs."""

import hashlib
import json
from pathlib import Path
import subprocess
import time
from uuid import uuid4

from contract import validate
from storage import LATEST, REPLAY_PATH, ROOT, atomic_json, read_json, utc_now

HERE = Path(__file__).resolve().parent
COMPOSE = ("docker", "compose", "-p", "confluent-trust")
BROKER = "kafka:9092"


def compose(*args, data=None, timeout=90):
    result = subprocess.run(
        (*COMPOSE, *args), input=data, text=True, capture_output=True, timeout=timeout, cwd=ROOT,
    )
    if result.returncode:
        raise RuntimeError(f"{' '.join(args)} failed: {result.stderr}\n{result.stdout}")
    return result.stdout


def kafka(command, *args, data=None):
    return compose("exec", "-T", "kafka", f"/opt/kafka/bin/kafka-{command}.sh",
                   "--bootstrap-server", BROKER, *args, data=data)


def flink(path, *args):
    return compose("exec", "-T", "jobmanager", "curl", "-fsS", *args,
                   "http://localhost:8081" + path)


def capture(topic, offset):
    record = kafka(
        "console-consumer", "--topic", topic, "--partition", "0", "--offset", str(offset),
        "--max-messages", "1", "--timeout-ms", "30000",
        "--formatter-property", "print.timestamp=true",
        "--formatter-property", "print.partition=true",
        "--formatter-property", "print.offset=true",
    ).strip()
    timestamp, partition, position, payload = record.split("\t", 3)
    if partition != "Partition:0" or position != f"Offset:{offset}":
        raise ValueError(f"Unexpected Kafka coordinate on {topic}: {record}")
    return {"partition": 0, "offset": offset,
            "kafka_timestamp_ms": int(timestamp.split(":", 1)[1]), "value": json.loads(payload)}


def await_job(name, states, timeout=45):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        matches = [job for job in json.loads(flink("/jobs/overview"))["jobs"] if job["name"] == name]
        if len(matches) == 1 and matches[0]["state"] in states:
            return matches[0]
        if matches and matches[0]["state"] in {"FAILED", "CANCELED", "FINISHED"}:
            raise RuntimeError(f"Flink reached unexpected terminal state: {matches[0]}")
        time.sleep(0.5)
    raise TimeoutError(f"Flink job {name} did not reach {states}")


def new_snapshot(run_id, started_at):
    replay = read_json(ROOT / REPLAY_PATH)
    return {
        "schema_version": 1, "run_id": run_id, "revision": 0, "status": "running",
        "pipelines": {},
        "reconciliation": {
            "method": "Reference sum of the first observed delta per (sku, event_id), in Kafka partition order. Gap is observed minus expected.",
            "steps": [], "incidents": [],
        },
        "duplicate_evidence": [],
        "metrics": {"source_records_captured": 0, "faulty_updates_captured": 0,
                    "corrected_updates_captured": 0, "basis": "Kafka records captured at explicit partition offsets"},
        "downstream_dependencies": [
            {"id": "available-to-promise", "description": "Example fulfillment consumer of the inventory balance", "synthetic": True}
        ],
        "remediation_candidates": [
            {"id": "processing-time-first-seen", "description": "Apply the corrected continuous SQL and validate the changelog",
             "validation": "Compared with the faulty pipeline in this session"},
            {"id": "bounded-fixture-replay", "description": "Replay the original four events against both bounded SQL variants",
             "validation": "Preserved Phase 1 Kafka evidence"},
        ],
        "bounded_replay": {
            "run_id": replay["run_id"], "evidence_path": REPLAY_PATH,
            "fixture_relationship": "The original four logical events; the live run adds timestamps and a fifth shipment as a progress marker.",
            "faulty_units": replay["variants"]["faulty"]["output_records"][0]["value"]["available_units"],
            "deduplicated_units": replay["variants"]["deduplicated"]["output_records"][0]["value"]["available_units"],
        },
        "ai_hypotheses": [],
        "provenance": {"read_from": ["Kafka console consumer", "Flink REST job overview", REPLAY_PATH],
                       "demo_started_at": started_at, "captured_at": started_at,
                       "last_input_kafka_timestamp_ms": None},
        "limitations": [
            "Synthetic event time is retained as a payload string. The live query uses Flink processing time and has no watermarks.",
            "First-seen and aggregate state have no TTL for this session. No checkpoint recovery test was run.",
            "Single-partition, single-SKU fixture. Conflicting payloads under the same event ID and partition reordering are outside this run.",
            "At the duplicate step the corrected output is the last observed row. The fifth record and final Kafka end offsets verify suppression.",
        ],
    }


def publish(snapshot, run_dir):
    snapshot["revision"] += 1
    snapshot["provenance"]["captured_at"] = utc_now()
    validate(snapshot)
    atomic_json(run_dir / "verification.json", snapshot)
    atomic_json(LATEST, snapshot)


def start_pipeline(variant, input_topic, output_topic, run_dir, submitted):
    sink_name = output_topic.replace("-", "_")
    name = f"insert-into_default_catalog.default_database.{sink_name}"
    sql = (HERE / "tables.sql").read_text() + "\n" + (HERE / f"{variant}.sql").read_text()
    for token, value in (("@INPUT_TOPIC@", input_topic), ("@OUTPUT_TOPIC@", output_topic), ("@SINK_TABLE@", sink_name)):
        sql = sql.replace(token, value)
    (run_dir / f"{variant}.sql").write_text(sql)
    submitted.append(name)
    log = compose("exec", "-T", "jobmanager", "/opt/flink/bin/sql-client.sh", "-f", "/dev/stdin", data=sql)
    (run_dir / f"{variant}-flink.log").write_text(log)
    job = await_job(name, {"RUNNING"})
    return {"pipeline_id": output_topic, "flink_job_id": job["jid"], "name": name,
            "started_at_ms": job["start-time"], "flink_state": job["state"],
            "input_topic": input_topic, "output_topic": output_topic,
            "sql": sql, "sql_sha256": hashlib.sha256(sql.encode()).hexdigest()}


def reconcile(snapshot, source, faulty, corrected, emitted, seen):
    event = source["value"]
    identity = (event["sku"], event["event_id"])
    if identity in seen:
        snapshot["duplicate_evidence"].append({
            "sku": event["sku"], "event_id": event["event_id"],
            "kept_offset": seen[identity]["offset"], "repeat_offset": source["offset"],
        })
    seen.setdefault(identity, source)
    expected = sum(record["value"]["quantity_delta"] for record in seen.values())
    captured_at = utc_now()
    gaps = {}
    for label, record, variant in (("faulty", faulty, "faulty"), ("corrected", corrected, "deduplicated")):
        observed = record["value"]["available_units"]
        gap = observed - expected
        gaps[f"{label}_gap_units"] = gap
        if gap:
            snapshot["reconciliation"]["incidents"].append({
                "id": f"{snapshot['run_id']}-{label}-{source['offset']}",
                "kind": "inventory_balance_mismatch", "detection": "deterministic_reconciliation",
                "pipeline_id": snapshot["pipelines"][variant]["pipeline_id"], "sku": event["sku"],
                "source_offset": source["offset"], "expected_units": expected,
                "observed_units": observed, "gap_units": gap, "detected_at": captured_at,
            })
    snapshot["reconciliation"]["steps"].append({
        "source": source, "faulty_output": faulty, "corrected_output": corrected,
        "corrected_update_emitted": emitted, "expected_units": expected, "expected_applied_events": len(seen),
        "captured_at": captured_at, **gaps,
    })
    snapshot["provenance"]["last_input_kafka_timestamp_ms"] = source["kafka_timestamp_ms"]
    metrics = snapshot["metrics"]
    metrics["source_records_captured"] += 1
    metrics["faulty_updates_captured"] += 1
    metrics["corrected_updates_captured"] += int(emitted)


def verify(snapshot):
    steps = snapshot["reconciliation"]["steps"]
    for output, balances, counts in (
        ("faulty_output", [100, 70, 90, 60, 65], [1, 2, 3, 4, 5]),
        ("corrected_output", [100, 70, 90, 90, 95], [1, 2, 3, 3, 4]),
    ):
        actual = [(step[output]["value"]["available_units"], step[output]["value"]["applied_events"]) for step in steps]
        if actual != list(zip(balances, counts)):
            raise ValueError(f"Unexpected changelog for {output}: {actual}")
    if [i["source_offset"] for i in snapshot["reconciliation"]["incidents"]] != [3, 4]:
        raise ValueError("Expected initial duplicate discrepancy and its carry-forward")
    if [step["corrected_update_emitted"] for step in steps] != [True, True, True, False, True]:
        raise ValueError("Corrected pipeline did not suppress the duplicate as expected")


def main():
    run_id = "inventory-live-" + uuid4().hex[:12]
    run_dir = ROOT / "runs" / run_id
    run_dir.mkdir(parents=True)
    snapshot = new_snapshot(run_id, utc_now())
    input_topic = run_id + "-in"
    outputs = {variant: f"{run_id}-{variant}-out" for variant in ("faulty", "deduplicated")}
    submitted = []
    completed = False
    try:
        for topic in (input_topic, *outputs.values()):
            kafka("topics", "--create", "--topic", topic, "--partitions", "1", "--replication-factor", "1",
                  "--config", "retention.ms=86400000")
        for variant, output in outputs.items():
            snapshot["pipelines"][variant] = start_pipeline(variant, input_topic, output, run_dir, submitted)
        publish(snapshot, run_dir)
        seen = {}
        corrected_offset = 0
        fixture = (HERE / "inventory.jsonl").read_text().splitlines()
        for offset, payload in enumerate(fixture):
            kafka("console-producer", "--topic", input_topic, "--command-property", "acks=all", data=payload + "\n")
            source = capture(input_topic, offset)
            if source["value"] != json.loads(payload):
                raise ValueError("Kafka input differs from the synthetic fixture")
            if source["kafka_timestamp_ms"] < max(job["started_at_ms"] for job in snapshot["pipelines"].values()):
                raise ValueError("Input timestamp precedes one of the Flink jobs")
            faulty = capture(outputs["faulty"], offset)
            event = source["value"]
            emitted = (event["sku"], event["event_id"]) not in seen
            if emitted:
                corrected = capture(outputs["deduplicated"], corrected_offset)
                corrected_offset += 1
            reconcile(snapshot, source, faulty, corrected, emitted, seen)
            publish(snapshot, run_dir)
            print(f"{event['event_id']}: faulty={faulty['value']['available_units']}, corrected={corrected['value']['available_units']}", flush=True)
        verify(snapshot)
        end_offsets = {}
        for topic, count in ((input_topic, 5), (outputs["faulty"], 5), (outputs["deduplicated"], 4)):
            end = kafka("get-offsets", "--topic", topic, "--time", "latest").strip()
            if end != f"{topic}:0:{count}":
                raise ValueError(f"Unexpected Kafka end offset: {end}")
            end_offsets[topic] = {"partition": 0, "end_offset": count, "raw": end}
        atomic_json(run_dir / "kafka-end-offsets.json", end_offsets)
        jobs = json.loads(flink("/jobs/overview"))["jobs"]
        by_id = {job["jid"]: job for job in jobs}
        if any(by_id[job["flink_job_id"]]["state"] != "RUNNING" for job in snapshot["pipelines"].values()):
            raise ValueError("Expected both unbounded jobs to remain running")
        atomic_json(run_dir / "flink-running.json", {variant: by_id[job["flink_job_id"]]
                    for variant, job in snapshot["pipelines"].items()})
        completed = True
    finally:
        cleanup_errors = []
        for name in submitted:
            try:
                jobs = json.loads(flink("/jobs/overview"))["jobs"]
                for job in jobs:
                    if job["name"] == name and job["state"] not in {"CANCELED", "FAILED", "FINISHED"}:
                        flink(f"/jobs/{job['jid']}?mode=cancel", "-X", "PATCH")
                        state = await_job(name, {"CANCELED"})["state"]
                        for pipeline in snapshot["pipelines"].values():
                            if pipeline["name"] == name:
                                pipeline["flink_state"] = state
            except (RuntimeError, TimeoutError, subprocess.TimeoutExpired) as error:
                cleanup_errors.append(str(error))
        if len(snapshot["pipelines"]) == 2:
            snapshot["status"] = "verified" if completed and not cleanup_errors else "failed"
            publish(snapshot, run_dir)
        if cleanup_errors:
            raise RuntimeError("Job cleanup could not be verified: " + "; ".join(cleanup_errors))
    print(f"Verified live run and job shutdown: {run_dir}", flush=True)


if __name__ == "__main__":
    main()

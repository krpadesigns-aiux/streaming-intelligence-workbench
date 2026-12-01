"""Runtime contract shared by the capture process and API boundary."""

from datetime import datetime
import re


class Timestamp:
    pass


class OptionalValue:
    def __init__(self, schema):
        self.schema = schema


COORDINATE = {"partition": int, "offset": int, "kafka_timestamp_ms": int}
INPUT = dict(COORDINATE, value={
    "fixture_sequence": int, "sku": str, "event_id": str, "event_type": str,
    "quantity_delta": int, "event_time": Timestamp,
})
OUTPUT = dict(COORDINATE, value={"sku": str, "available_units": int, "applied_events": int})
JOB = {
    "pipeline_id": str, "flink_job_id": str, "name": str,
    "started_at_ms": int, "flink_state": str, "input_topic": str, "output_topic": str,
    "sql": str, "sql_sha256": str,
}
STEP = {
    "source": INPUT, "faulty_output": OUTPUT, "corrected_output": OUTPUT,
    "corrected_update_emitted": bool, "expected_units": int, "expected_applied_events": int,
    "faulty_gap_units": int, "corrected_gap_units": int, "captured_at": Timestamp,
}
INCIDENT = {
    "id": str, "kind": str, "detection": str, "pipeline_id": str, "sku": str,
    "source_offset": int, "expected_units": int, "observed_units": int, "gap_units": int,
    "detected_at": Timestamp,
}
SNAPSHOT = {
    "schema_version": int, "run_id": str, "revision": int, "status": str,
    "pipelines": {"faulty": JOB, "deduplicated": JOB},
    "reconciliation": {"method": str, "steps": [STEP], "incidents": [INCIDENT]},
    "duplicate_evidence": [{"sku": str, "event_id": str, "kept_offset": int, "repeat_offset": int}],
    "metrics": {"source_records_captured": int, "faulty_updates_captured": int,
                "corrected_updates_captured": int, "basis": str},
    "downstream_dependencies": [{"id": str, "description": str, "synthetic": bool}],
    "remediation_candidates": [{"id": str, "description": str, "validation": str}],
    "bounded_replay": {"run_id": str, "evidence_path": str, "fixture_relationship": str,
                       "faulty_units": int, "deduplicated_units": int},
    "ai_hypotheses": [str],
    "provenance": {"read_from": [str], "demo_started_at": Timestamp,
                   "captured_at": Timestamp, "last_input_kafka_timestamp_ms": OptionalValue(int)},
    "limitations": [str],
}


def check(value, schema, path="$"):
    if isinstance(schema, OptionalValue):
        if value is not None:
            check(value, schema.schema, path)
    elif schema is Timestamp:
        if type(value) is not str or not value.endswith("Z"):
            raise ValueError(f"{path}: expected UTC timestamp")
        try:
            datetime.fromisoformat(value[:-1] + "+00:00")
        except ValueError as error:
            raise ValueError(f"{path}: invalid timestamp") from error
    elif isinstance(schema, dict):
        if type(value) is not dict or value.keys() != schema.keys():
            raise ValueError(f"{path}: unexpected or missing fields")
        for key, field in schema.items():
            check(value[key], field, f"{path}.{key}")
    elif isinstance(schema, list):
        if type(value) is not list:
            raise ValueError(f"{path}: expected array")
        for index, item in enumerate(value):
            check(item, schema[0], f"{path}[{index}]")
    elif type(value) is not schema:
        raise ValueError(f"{path}: expected {schema.__name__}")


def validate(snapshot):
    check(snapshot, SNAPSHOT)
    if snapshot["schema_version"] != 1 or snapshot["status"] not in {"running", "verified", "failed"}:
        raise ValueError("Unsupported evidence version or capture status")
    for job in snapshot["pipelines"].values():
        if not re.fullmatch(r"[0-9a-f]{32}", job["flink_job_id"]):
            raise ValueError("Invalid Flink job ID")
    for step in snapshot["reconciliation"]["steps"]:
        for pipeline in ("faulty", "corrected"):
            if step[f"{pipeline}_output"]["value"]["available_units"] - step["expected_units"] != step[f"{pipeline}_gap_units"]:
                raise ValueError("Reconciliation gap does not match the captured balance")
    return snapshot

import hashlib
import json
import sys
from pathlib import Path


def read_records(path, expected_count):
    records = []
    for line in path.read_text().splitlines():
        partition, offset, payload = line.split("\t", 2)
        if partition != "Partition:0" or offset != f"Offset:{len(records)}":
            raise ValueError(f"Unexpected Kafka coordinates in {path}: {partition}, {offset}")
        records.append({"partition": 0, "offset": len(records), "value": json.loads(payload)})
    if len(records) != expected_count:
        raise ValueError(f"Expected {expected_count} Kafka records in {path}")
    return records


def require_end_offset(path, topic, count):
    actual = path.read_text().strip()
    if actual != f"{topic}:0:{count}":
        raise ValueError(f"Unexpected Kafka end offset in {path}: {actual}")


def main(directory, run_id):
    fixture = Path("fixtures/inventory.jsonl").read_bytes()
    expected_input = [json.loads(line) for line in fixture.splitlines()]
    variants = {}
    for variant, units, applied in (("faulty", 60, 4), ("deduplicated", 90, 3)):
        input_topic = f"{run_id}-{variant}-in"
        output_topic = f"{run_id}-{variant}-out"
        for role, topic, count in (("input", input_topic, 4), ("output", output_topic, 1)):
            require_end_offset(directory / f"{variant}-{role}-offsets.txt", topic, count)
        inputs = read_records(directory / f"{variant}-input.tsv", 4)
        outputs = read_records(directory / f"{variant}-output.tsv", 1)
        if [record["value"] for record in inputs] != expected_input:
            raise ValueError(f"{variant} Kafka input differs from fixture")
        expected = {"sku": "SKU-001", "available_units": units, "applied_events": applied}
        if outputs[0]["value"] != expected:
            raise ValueError(f"{variant} Kafka output differs from {expected}")
        jobs = json.loads((directory / f"{variant}-flink-jobs.json").read_text())["jobs"]
        name = f"insert-into_default_catalog.default_database.{output_topic.replace('-', '_')}"
        matches = [job for job in jobs if job["name"] == name]
        if len(matches) != 1 or matches[0]["state"] != "FINISHED":
            raise ValueError(f"No unique FINISHED Flink job for {output_topic}")
        variants[variant] = {
            "flink_job_id": matches[0]["jid"],
            "flink_job_state": matches[0]["state"],
            "input_topic": input_topic,
            "input_end_offset": 4,
            "input_records": inputs,
            "output_topic": output_topic,
            "output_end_offset": 1,
            "output_records": outputs,
            "sql_sha256": hashlib.sha256((directory / f"{variant}.sql").read_bytes()).hexdigest(),
        }
    duplicate_groups = {}
    for record in variants["deduplicated"]["input_records"]:
        event = record["value"]
        identity = (event["sku"], event["event_id"])
        duplicate_groups.setdefault(identity, []).append(record)
    findings = []
    for (sku, event_id), records in duplicate_groups.items():
        if len(records) > 1:
            first, *repeated = sorted(records, key=lambda record: record["value"]["fixture_sequence"])
            findings.append({
                "sku": sku,
                "event_id": event_id,
                "kept_offset": first["offset"],
                "excluded_offsets": [record["offset"] for record in repeated],
                "excluded_delta": sum(record["value"]["quantity_delta"] for record in repeated),
            })
    report = {
        "schema_version": 1,
        "status": "verified",
        "run_id": run_id,
        "fixture_sha256": hashlib.sha256(fixture).hexdigest(),
        "execution_mode": "bounded Kafka replay in Flink batch mode",
        "variants": variants,
        "duplicate_findings": {
            "basis": "derived from captured Kafka input and the corrected SQL ordering rule",
            "input_topic": variants["deduplicated"]["input_topic"],
            "partition": 0,
            "identities": findings,
        },
    }
    (directory / "verification.json").write_text(json.dumps(report, indent=2) + "\n")
    print("Verified Kafka output: faulty 60 units (4 events), deduplicated 90 units (3 events).")


if __name__ == "__main__":
    main(Path(sys.argv[1]), sys.argv[2])

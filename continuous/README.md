# Phase 2 · Continuous inventory and investigation evidence

This phase adds two unbounded local Apache Flink SQL jobs to the existing Kafka and Flink stack. Both read the same live input topic with independent consumer groups, and each writes a JSON upsert changelog keyed by SKU to its own output topic. Each invocation uses three new topics. The bounded Phase 1 SQL, fixture, guide, and verified replay evidence remain available at their original paths.

## Start, observe, and stop

From the workbench root, start the existing stack:

```bash
docker compose -p confluent-trust up -d --build --wait
python3 -B continuous/api.py
```

In another terminal, observe SSE while the demo runs:

```bash
curl -N http://127.0.0.1:8765/api/events
```

In a third terminal, run the producer and verifier:

```bash
python3 -B continuous/demo.py
```

The demo waits for both Flink jobs to reach RUNNING, publishes one input at a time, reads Kafka outputs, checks partition end offsets, and verifies the jobs are still RUNNING before explicitly canceling them. Capture files are written under `runs/inventory-live-<id>/`. Stop the API with Ctrl+C. When the shared stack is idle, run `docker compose -p confluent-trust stop` to stop its services while retaining containers and the Kafka volume. Docker access is required by the demo. Python 3.9+ and Docker Compose are sufficient. The API uses only the Python standard library.

## Verified behavior

| Step | Input | Faulty output | Corrected balance | Reference balance |
|---|---|---:|---:|---:|
| 1 | INV-001, +100 | 100 | 100 | 100 |
| 2 | ORD-101, −30 | 70 | 70 | 70 |
| 3 | SHP-201, +20 | 90 | 90 | 90 |
| 4 | Duplicate ORD-101, −30 | 60 | 90 carried forward | 90 |
| 5 | SHP-202, +5 | 65 | 95 | 95 |

The fifth record is a progress marker. The corrected branch wrote its next upsert at offset 3 with 95 units, and the partition end offset was 4. This verifies that observed corrected output contained four records total and skipped the duplicate. At the duplicate step, the API carries forward the previous corrected record. Verification of suppression is complete only when the progress marker and end-offset check pass.

The reference independently sums the first observed delta for each `(sku, event_id)` in Kafka partition order. Two deterministic discrepancy observations record the initial −30 gap and its carry-forward on the faulty branch. The corrected branch has zero gap throughout. AI hypotheses are an empty array because no model was invoked.

## Evidence contract

The runtime schema is in [contract.py](contract.py). The producer validates each snapshot before publishing it atomically, and the local API validates every snapshot it reads. Evidence schema version 1 contains:

| Field | Contents |
|---|---|
| `pipelines` | Faulty and corrected pipeline IDs, Flink IDs and states, start timestamps, Kafka topics, resolved SQL and SHA-256 |
| `reconciliation` | Reference calculation, per-step source event ID and event time, Kafka record timestamp, partition and offset, observed records, expected quantity and event count, signed gaps, and detected discrepancies |
| `duplicate_evidence` | Identity and retained/repeated source offsets |
| `metrics` | Counts of source records and output updates read at exact Kafka offsets. Flink REST job/task metadata is captured separately in the run directory. |
| `downstream_dependencies` | Example fulfillment consumer, marked synthetic. Nothing reads the live output on its behalf. |
| `remediation_candidates` | Corrected live SQL and the original bounded replay, with the scope of each verification |
| `bounded_replay` | Preserved run identifier, provenance path, original result, and relationship to the augmented live fixture |
| `provenance`, `status`, `revision` | Sources, timestamp of capture, last input timestamp, capture status, and increasing revision within the run |
| `ai_hypotheses`, `limitations` | Model-generated hypotheses if added in a later version, and known interpretation limits |

## Local API contract

All routes are read-only and listen on `127.0.0.1:8765` by default. Use `--port` to change the port.

| GET route | Response |
|---|---|
| `/health` | API process health |
| `/api/snapshot` | Latest validated evidence snapshot |
| `/api/pipelines` | Latest captured pipeline states and capture timestamp |
| `/api/incidents` | Deterministic discrepancy observations and separate AI hypotheses |
| `/api/evidence`, `/api/evidence/<run-id>` | Latest validated investigation evidence. The ID route matches the latest available run. |
| `/api/replays` | Preserved Phase 1 bounded replay record |
| `/api/events` | SSE `snapshot` events with a `run-id:revision` ID and the complete validated snapshot |

A snapshot routes to the latest local capture, falling back to checked-in evidence if none is present. Unknown routes, unknown run IDs, and absent streaming captures return 404. Invalid evidence returns 503 before a response starts. SSE sends the latest snapshot followed by changes, with a heartbeat during idle periods. It suppresses the exact `Last-Event-ID` on reconnect. It does not retain intervening revisions. The API reads only the verifier’s capture files and does not query Kafka or Flink on request.

## Time, state, and delivery limits

- **Event time** comes from the synthetic payload and is recorded as UTC. The repeated order carries the original event time. Kafka record timestamps separately show when the input was appended by the producer during the run.
- **Processing time** comes from Flink’s `PROCTIME()`. The corrected SQL keeps the first processed row per identity. With one input partition this agrees with Kafka offset order in the observed session. The original bounded replay uses fixture sequence as its tie-breaking order.
- **State retention** is explicitly unlimited for the short demo. Flink keeps seen identities and per-SKU aggregate state for the job’s lifetime. Kafka topics use 24-hour, segment-based retention. Kafka retention does not expire Flink state.
- **Watermarks and late data** are outside this processing-time design. A newly observed identity contributes immediately regardless of its payload event time. A duplicate of a retained identity is suppressed. No event-time completeness, cross-partition ordering, or conflicting same-ID update behavior was tested.
- **Recovery and scope.** A single broker, one task slot per pipeline, and no checkpoint/recovery verification were used. These results establish incremental processing and duplicate suppression in the observed run. Production state sizing, exactly-once recovery, long-lived API operation, and real downstream impact remain unverified.

[Apache Flink deduplication](https://nightlies.apache.org/flink/flink-docs-release-2.2/docs/sql/reference/queries/deduplication/) · [Apache Flink upsert Kafka](https://nightlies.apache.org/flink/flink-docs-release-2.2/docs/connectors/table/upsert-kafka/)

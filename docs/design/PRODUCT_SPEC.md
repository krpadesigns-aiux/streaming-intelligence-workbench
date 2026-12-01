# Streaming Intelligence — Product Specification v0.1

Status: proposed interview proof-of-work specification, November 30, 2026. Not an official Confluent product or validated customer requirement.

## Goal and user
Demonstrate Staff-level technical product design for IBM Confluent Processing + AI (144992). A data engineer investigating incorrect streaming results needs to understand the cause, assess potential downstream impact, evaluate a processing change and verify the outcome. Industry-neutral technical workflow; synthetic retail inventory is the demonstration dataset. Do not recreate cluster management, agent creation, full SQL workspaces or production deployment.

## Verified implementation evidence
Phase 1: bounded Kafka replay using Flink batch mode, four input events; faulty 60 units / 4 applied, corrected 90 / 3 applied. Phase 2: two continuous Flink jobs, five synthetic events injected after RUNNING; faulty balances 100,70,90,60,65; corrected 100,70,90,90 (no new record for duplicate),95. Five faulty updates, four corrected updates. Deterministic reconciliation detects 30-unit discrepancy. AI hypotheses empty. Single partition, processing-time deduplication without TTL; event time captured but watermarks not used. No cross-partition ordering, event-time completeness or exactly-once recovery verification. Services stopped after verification. The verified backend exposes an empty AI hypotheses array. P0 uses a deterministic development adapter.

Fixture: INV-001 +100, ORD-101 -30, SHP-201 +20, duplicate ORD-101 -30, SHP-202 +5. Use actual record identifiers, offsets, timestamps, SQL and job IDs from API rather than inventing them. Distinguish bounded and continuous captures.

## Navigation and workflow
- Overview: latest capture or live session, discrepancy, status and entry to investigation. Avoid a large generic dashboard.
- Pipelines: selected processing topology, input/output topics, SQL and captured job status. Illustrative downstream nodes visibly labeled.
- Investigations: primary workspace; summary, timeline, evidence, hypotheses, impact, remediation and validation. Preserve selection across views and chat.
- Activity: actual recorded actions, validation runs and receipts; empty state until evidence exists.
- Contextual assistant: collapsible right panel; selected pipeline, record, investigation and capture revision visible. Read-only until separately implemented and tested controls exist.

Primary demonstration: select incident -> inspect duplicate and original Kafka records -> inspect actual SQL -> compare 65 vs 95 continuous evidence -> inspect potential impact -> compare remediation alternatives -> view bounded replay 60 vs 90 separately -> review limitations -> finish at Verified in prior sandbox runs. A previously captured test is not a newly executed change. Do not claim production resolution.

## Scope gates
P0 UI: evidence-connected overview/incident, investigation, evidence inspector, comparison and replay report, assistant integration with explicit adapter label. P1: interactive topology and activity, actual run controls only after backend gate. No speculative production deployment or generalized platform. Prefer one end-to-end journey over six disconnected views.

## Backend integration
Preserve existing Python API and fixtures; no forced Node backend migration. Inspect continuous/contract.py, continuous/README.md, evidence/continuous/verification.json and actual API schema before writing typed client adapters. Existing read routes reported: GET /api/snapshot, /api/pipelines, /api/incidents, /api/evidence, /api/evidence/<run-id>, /api/replays, /api/events (SSE). P0 uses the existing GET API. Authorization, execution and new receipts are P1 capabilities requiring backend implementation. Validate at boundary. Distinguish snapshot timestamp, event time, record timestamp and capture-time job status. Reconnect by fetching a new snapshot; SSE history is not retained. Explicit live/captured/disconnected labels, never infer a currently running job from historical RUNNING state. Preserve all existing evidence and checksums.

## Source references
- https://docs.confluent.io/cloud/current/ai/streaming-agents/manage-agents-console.html
- https://github.com/confluentinc/quickstart-streaming-agents/blob/master/LAB3-Walkthrough.md
- https://www.confluent.io/blog/2026-q2-confluent-intelligence-update/

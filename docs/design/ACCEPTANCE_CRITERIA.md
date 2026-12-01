# Acceptance criteria and handoff gate v0.1

All are prospective except reported Phase 1/2 tests. No fake passes. Record test command, fixture/capture ID, output and limitations.

## P0 — evidence-connected product
- Start existing services following their README; preserve existing evidence and checksum tests. Do not require paid resources. Verify API schema and route behavior locally.
- Capture mode clearly indicated; no stale RUNNING label represented as live. SSE updates when connected; reconnect fetches latest snapshot; disconnected mode retains labeled last capture. Loading, empty and error states present.
- Continuous evidence shows faulty 65, corrected 95, five vs four output updates; duplicate at offset 3 leaves corrected 90 carried forward; subsequent shipment produces 95. Live suppression is verified after the fifth event and final Kafka end-offset check. Bounded replay separately shows 60 vs 90. Values come from API, not hardcoded demo UI.
- Selecting original or duplicate synchronizes inspector, timeline and assistant context. Captured JSON matches the parsed API record; broker value bytes and headers are unavailable; missing values labeled. Expected balances and calculated discrepancy identified as derived where appropriate.
- Summary and assistant distinguish deterministic observations from model interpretation; evidence links resolve to actual records. Potential downstream consumers clearly synthetic. SQL shown matches executed SQL/hash where provided. No fabricated confidence or production readiness.
- Remediation compares actual known strategy and alternatives, identifies processing-time, single-partition, no TTL, no watermark and recovery limitations. Simulation labeled; prior replay is not a new execution.
- One connected responsive desktop journey works; keyboard, focus, screen reader, contrast, zoom and graph alternatives checked. Storybook documents key custom components. Browser console and critical flow tests pass.

## P1 — genuine AI and consequential actions (gated)
- Model integration only with explicit provider configuration and cost approval; deterministic fallback clearly labeled. Report model/version and behavioral evaluation evidence separately.
- If run action implemented, verify approval precedes mutation, exact proposal binding, rejection of altered proposal, no double dispatch, unknown outcome reconciliation, failure/cancellation states, fresh output receipt. Tests must prove enforcement server-side; disabled/unavailable if not built. No production actions.

## Interview demo
Show one coherent journey in 3–5 minutes: discrepancy -> evidence -> explanation -> SQL/remediation -> actual replay comparison -> risks -> verified historical sandbox validation. Explain design decisions, alternatives and architecture. Explicitly disclose local Apache Flink vs managed Confluent Intelligence, Carbon substitute, synthetic data/lineage, test limits and AI mode. No invented business metrics or claim of Confluent affiliation. Document unresolved items and stop when the journey is credible rather than expanding scope.

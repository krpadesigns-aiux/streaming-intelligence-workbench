# Component registry v0.1

Use official Carbon APIs; verify versions and compatibility. Reuse prior project patterns only after examining existing code and licenses, no edits to originals. Do not create wrappers without a clear behavior need.

| Component | Foundation | Required states and interaction |
|---|---|---|
| AppShell | Carbon header/side nav | expanded/collapsed, active route, skip link, sandbox label |
| CaptureStatus | Custom Carbon Tag/notification | live, captured, reconnecting, disconnected, missing; timestamp |
| MetricComparison | Custom | observed, expected, discrepancy; same run ID; loading/missing |
| InvestigationSummary | Custom | deterministic finding, AI interpretation, unsupported, stale; linked evidence |
| EventTable | Carbon DataTable | original/duplicate, select, sort/filter, empty/loading/error; stable record key |
| EventTimeline | Custom | no emission for duplicate indicated distinctly; observed vs derived values; keyboard equivalent |
| KafkaRecordInspector | Custom tabs/table | summary, captured JSON, Kafka metadata and original comparison; copy captured JSON. Identify records by topic, partition and offset. Broker bytes and headers are unavailable. |
| EvidenceCard | Custom | source, record ID, capture time, observed/inferred/synthetic/unavailable; selected/deep link |
| HypothesisTable | Carbon table | supported, not supported by current evidence, unresolved; no fake percentages |
| DependencyGraph | Text dependency view in P0 | observed vs illustrative edges, selected node, text equivalent, potential impact |
| SqlDiff | Carbon CodeSnippet or accessible text in P0 | actual baseline/proposed SQL, generated vs executed, read-only, line reference; fallback accessible text |
| RemediationOptions | Carbon selection + custom details | verified local strategy vs unimplemented alternatives; tradeoffs |
| ReplayComparison | Custom | bounded and continuous runs separated, fixture ID, SQL hash, actual outputs, no-result/error |
| ContextualAssistant | @carbon/ai-chat | explicit adapter/model indicator, context chips, evidence links, stop where supported, loading/error |
| ActionProposalCard | Custom | draft, reviewed, stale, blocked, approved; only supported actions |
| AuthorizationDialog | Carbon modal | scope, risks, specific revision; cancel default where appropriate; focus restore |
| ExecutionProgress | Custom | queued, running, reconciling, failed, canceled, unknown; actual status only |
| OutcomeReceipt | Custom | new verified receipt vs prior validation, unresolved/failed, evidence links |
| ActivityLog | Carbon table | real recorded actions only; empty state |

Storybook: prioritize EvidenceCard, CaptureStatus, EventTable/Inspector, ReplayComparison, assistant custom evidence content and ActionProposal/OutcomeReceipt states. Build stories for missing data, long IDs, duplicate without emission, stale context, disconnected, unsupported action, failed and unknown outcomes; run a11y tests and manually test keyboard. Document inputs, outputs, status mapping and evidence provenance. Use Carbon for generic button/table/form/dialog rather than reimplementing.

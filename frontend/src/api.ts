import { z } from 'zod';

const coordinates = { partition: z.number().int().nonnegative(), offset: z.number().int().nonnegative(), kafka_timestamp_ms: z.number().int() };
const source = z.object({ ...coordinates, value: z.object({
  fixture_sequence: z.number().int(), sku: z.string(), event_id: z.string(), event_type: z.string(),
  quantity_delta: z.number().int(), event_time: z.iso.datetime(),
}) });
const value = z.object({ sku: z.string(), available_units: z.number().int(), applied_events: z.number().int() });
const output = z.object({ ...coordinates, value });
const job = z.object({
  pipeline_id: z.string(), flink_job_id: z.string().regex(/^[a-f0-9]{32}$/), name: z.string(),
  started_at_ms: z.number().int(), flink_state: z.string(), input_topic: z.string(), output_topic: z.string(),
  sql: z.string(), sql_sha256: z.string().regex(/^[a-f0-9]{64}$/),
});
const step = z.object({
  source, faulty_output: output, corrected_output: output, corrected_update_emitted: z.boolean(),
  expected_units: z.number().int(), expected_applied_events: z.number().int(),
  faulty_gap_units: z.number().int(), corrected_gap_units: z.number().int(), captured_at: z.iso.datetime(),
}).refine(s => s.faulty_output.value.available_units - s.expected_units === s.faulty_gap_units &&
  s.corrected_output.value.available_units - s.expected_units === s.corrected_gap_units);
export const snapshotSchema = z.object({
  schema_version: z.literal(1), run_id: z.string(), revision: z.number().int().positive(),
  status: z.enum(['running', 'verified', 'failed']),
  pipelines: z.object({ faulty: job, deduplicated: job }),
  reconciliation: z.object({ method: z.string(), steps: z.array(step), incidents: z.array(z.object({
    id: z.string(), kind: z.string(), detection: z.string(), pipeline_id: z.string(), sku: z.string(),
    source_offset: z.number().int(), expected_units: z.number().int(), observed_units: z.number().int(),
    gap_units: z.number().int(), detected_at: z.iso.datetime(),
  })) }),
  duplicate_evidence: z.array(z.object({ sku: z.string(), event_id: z.string(), kept_offset: z.number().int(), repeat_offset: z.number().int() })),
  metrics: z.object({ source_records_captured: z.number().int(), faulty_updates_captured: z.number().int(), corrected_updates_captured: z.number().int(), basis: z.string() }),
  downstream_dependencies: z.array(z.object({ id: z.string(), description: z.string(), synthetic: z.boolean() })),
  remediation_candidates: z.array(z.object({ id: z.string(), description: z.string(), validation: z.string() })),
  bounded_replay: z.object({ run_id: z.string(), evidence_path: z.string(), fixture_relationship: z.string(), faulty_units: z.number().int(), deduplicated_units: z.number().int() }),
  ai_hypotheses: z.array(z.string()),
  provenance: z.object({ read_from: z.array(z.string()), demo_started_at: z.iso.datetime(), captured_at: z.iso.datetime(), last_input_kafka_timestamp_ms: z.number().nullable() }),
  limitations: z.array(z.string()),
});
const replayVariant = z.object({
  flink_job_id: z.string(), flink_job_state: z.literal('FINISHED'), input_topic: z.string(), output_topic: z.string(),
  input_end_offset: z.number().int(), output_end_offset: z.number().int(), sql_sha256: z.string(),
  output_records: z.array(z.object({ partition: z.number().int(), offset: z.number().int(), value })).min(1),
});
export const replaySchema = z.object({ replays: z.array(z.object({
  run_id: z.string(), status: z.literal('verified'), execution_mode: z.string(), fixture_sha256: z.string(),
  variants: z.object({ faulty: replayVariant, deduplicated: replayVariant }),
})) });
export type Snapshot = z.infer<typeof snapshotSchema>;
export type Step = z.infer<typeof step>;
export type Replay = z.infer<typeof replaySchema>['replays'][number];
export type Pipeline = keyof Snapshot['pipelines'];

export function recordKey(snapshot: Snapshot, entry: Step) {
  return `${snapshot.pipelines.faulty.input_topic}:${entry.source.partition}:${entry.source.offset}`;
}
export class ApiError extends Error {
  constructor(public status: number) { super(`HTTP ${status}`); }
}
export async function get<T>(path: string, schema: z.ZodType<T>, signal?: AbortSignal) {
  const response = await fetch(path, { signal, cache: 'no-store' });
  if (!response.ok) throw new ApiError(response.status);
  return schema.parse(await response.json());
}

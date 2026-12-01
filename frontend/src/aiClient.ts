import { z } from 'zod';
import { recordKey } from './api';
import type { InvestigationContext, Target } from './assistant';

export const capabilities = z.object({ mode: z.enum(['model', 'deterministic']), model: z.string().nullable() });
const target = z.object({ section: z.enum(['evidence', 'impact', 'resolution']), anchor: z.string(), record: z.string().optional() });
const reference = z.object({ id: z.string(), label: z.string(), fact: z.string(), target });
const answer = z.object({
  mode: z.literal('model'), model: z.string(), run_id: z.string(), revision: z.number().int(),
  tools: z.array(z.string()), finding: z.string(), supporting: z.array(reference), conflicting: z.array(reference),
  hypotheses: z.array(z.string()), status: z.enum(['supported', 'insufficient', 'outside_scope']),
  impact: z.string(), remediation: z.string(), risks: z.array(z.string()), next_actions: z.array(z.string()),
});
const frame = z.discriminatedUnion('phase', [
  z.object({ phase: z.literal('retrieving') }), z.object({ phase: z.literal('reasoning') }),
  z.object({ phase: z.literal('complete'), result: answer }), z.object({ phase: z.literal('error'), error: z.string() }),
]);
export type ModelAnswer = z.infer<typeof answer>;
export type ModelPhase = 'retrieving' | 'reasoning';

const allowedAnchors = new Set(['investigation-finding', 'chart-heading', 'record-inspector', 'sql-comparison',
  'historical-replay', 'limitations', 'downstream-impact']);

function validateNavigation(target: Target, context: InvestigationContext) {
  return target.anchor && allowedAnchors.has(target.anchor) && (!target.record ||
    context.snapshot.reconciliation.steps.some(step => recordKey(context.snapshot, step) === target.record));
}

export async function askModel(question: string, context: InvestigationContext, history: string[],
  signal: AbortSignal, onPhase: (phase: ModelPhase) => void): Promise<ModelAnswer> {
  const incidents = context.snapshot.reconciliation.incidents;
  const selectedIncident = incidents.find(incident => incident.source_offset === context.selected?.source.offset) ?? incidents.at(-1);
  const response = await fetch('/api/investigation', {
    method: 'POST', headers: { 'Content-Type': 'application/json' }, signal,
    body: JSON.stringify({ question, history, incident_id: selectedIncident?.id, run_id: context.snapshot.run_id, revision: context.snapshot.revision,
      resource: context.resource, record: context.selected && recordKey(context.snapshot, context.selected),
      pipeline: context.pipeline, section: context.section ?? 'evidence' }),
  });
  if (!response.ok) {
    const error = await response.json().catch(() => ({}));
    throw new Error(typeof error.error === 'string' ? error.error : 'provider_unavailable');
  }
  if (!response.body) throw new Error('provider_unavailable');
  const decoder = new TextDecoder();
  const stream = response.body.getReader();
  let pending = '';
  try {
    while (true) {
      const chunk = await stream.read();
      if (chunk.done) break;
      pending += decoder.decode(chunk.value, { stream: true });
      if (pending.length > 65536) throw new Error('invalid_model_response');
      const lines = pending.split('\n');
      pending = lines.pop() ?? '';
      for (const line of lines) {
        const event = frame.parse(JSON.parse(line));
        if (event.phase === 'error') throw new Error(event.error);
        if (event.phase !== 'complete') {
          onPhase(event.phase);
          continue;
        }
        const result = event.result;
        if (result.run_id !== context.snapshot.run_id || result.revision !== context.snapshot.revision)
          throw new Error('stale_revision');
        if (![...result.supporting, ...result.conflicting].every(ref => validateNavigation(ref.target, context)))
          throw new Error('invalid_evidence_reference');
        return result;
      }
    }
  } finally {
    void stream.cancel().catch(() => {});
  }
  throw new Error('provider_unavailable');
}

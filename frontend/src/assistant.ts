import type { Resource } from './CaptureViews';
import { recordKey, type Pipeline, type Replay, type Snapshot, type Step } from './api';

export type Target = { section: 'evidence' | 'impact' | 'resolution'; record?: string; anchor?: string };
export type Answer = {
  text: string; links: { label: string; target: Target }[]; runId: string; revision: number;
  topic: 'resource' | 'duplicate' | 'sql' | 'impact' | 'replay' | 'record' | 'limitations' | 'unavailable';
};
export type InvestigationContext = { snapshot: Snapshot; pipeline: Pipeline; selected?: Step; resource?: Resource; replay?: Replay; section?: Target['section'] };
export interface InvestigationProvider {
  readonly label: string;
  answer(question: string, context: InvestigationContext, previous?: Answer, signal?: AbortSignal): Promise<Answer>;
}

export const deterministicProvider: InvestigationProvider = {
  label: 'Deterministic development mode',
  async answer(question, { snapshot, pipeline, selected, resource, replay }, previous) {
    const result = (topic: Answer['topic'], text: string, links: Answer['links'] = []): Answer =>
      ({ topic, text, links, runId: snapshot.run_id, revision: snapshot.revision });
    const unavailable = (text: string) => result('unavailable', text);
    const q = question.toLowerCase().trim();
    const steps = snapshot.reconciliation.steps;
    const duplicate = snapshot.duplicate_evidence[0];
    const repeated = steps.find(s => s.source.offset === duplicate?.repeat_offset);
    const link = (step: Step, label: string) => ({ label, target: { section: 'evidence' as const, record: recordKey(snapshot, step), anchor: 'record-inspector' } });
    if (!q || /\b(deploy|execute|approve|delete|restart|cancel|authorize)\b/.test(q))
      return unavailable('This assistant can inspect captured evidence. Execution and approval are unavailable.');
    const followUp = /^(why|how|tell me more|what about that|show me|explain that)[?.!]?$/.test(q);
    const prior = followUp && previous?.runId === snapshot.run_id && previous.revision === snapshot.revision ? previous.topic : undefined;

    if (/selected resource|topology|output topic|input topic/.test(q) || prior === 'resource') {
      if (!resource) return unavailable('Select a resource in the pipeline explorer first.');
      if (resource === 'downstream') return result('impact', 'The selected dependency is synthetic. The capture contains no measured downstream effect.',
        [{ label: 'Inspect dependency', target: { section: 'impact', anchor: 'downstream-impact' } }]);
      const job = snapshot.pipelines[pipeline];
      return result('resource', resource === 'input' ? `Kafka input ${job.input_topic} supplied ${snapshot.metrics.source_records_captured} captured records.` :
        `Flink job ${job.flink_job_id} writes to ${job.output_topic}. Its recorded state is ${job.flink_state} as of this capture.`,
        [{ label: 'Open captured SQL comparison', target: { section: 'resolution', anchor: 'sql-comparison' } }]);
    }
    if (/replay|bounded|historical/.test(q) || prior === 'replay') {
      if (!replay) return unavailable('The matching bounded replay record is unavailable for this capture.');
      const { faulty, deduplicated } = replay.variants;
      return result('replay', `Bounded replay recorded ${faulty.output_records[0].value.available_units} units with faulty SQL and ${deduplicated.output_records[0].value.available_units} with corrected SQL. It used the original four records. The continuous capture includes an additional shipment.`,
        [{ label: 'Open historical replay', target: { section: 'resolution', anchor: 'historical-replay' } }]);
    }
    if (/\bsql\b|query|remediat|row_number/.test(q) || prior === 'sql') {
      const branch = snapshot.pipelines[pipeline];
      const logic = pipeline === 'faulty' ? 'The baseline sums all captured deltas by SKU.' : 'The corrected query ranks rows per SKU and event ID by processing time, then keeps the first occurrence.';
      return result('sql', `${logic} The selected job’s captured SQL hash starts with ${branch.sql_sha256.slice(0, 12)}.`,
        [{ label: 'Open captured SQL comparison', target: { section: 'resolution', anchor: 'sql-comparison' } }]);
    }
    if (/impact|downstream|fulfill/.test(q) || prior === 'impact') {
      if (!snapshot.downstream_dependencies.length) return unavailable('No downstream dependencies were captured.');
      return result('impact', 'The listed dependency is an illustrative fulfillment consumer. The capture contains no measured downstream effect.',
        [{ label: 'Inspect dependency', target: { section: 'impact', anchor: 'downstream-impact' } }]);
    }
    if (/limit|watermark|retention|ttl|late|recovery|exactly.once/.test(q) || prior === 'limitations') {
      if (!snapshot.limitations.length) return unavailable('No technical limitations were supplied in this revision.');
      return result('limitations', snapshot.limitations.slice(0, 2).join(' '),
        [{ label: 'Review technical limitations', target: { section: 'resolution', anchor: 'limitations' } }]);
    }
    if (/selected|record|offset|timestamp/.test(q) && !/duplicate|original/.test(q) || prior === 'record') {
      if (!selected) return unavailable('Select a Kafka record in the event timeline to inspect its evidence.');
      const { value, offset, partition } = selected.source;
      return result('record', `${value.event_id} is captured at partition ${partition}, offset ${offset}. Its delta is ${value.quantity_delta} units and its payload event time is ${value.event_time}.`,
        [link(selected, 'Open selected Kafka record')]);
    }
    if (/duplicate|original|why|discrepancy|balance|happen|investigat|evidence/.test(q) || prior === 'duplicate') {
      if (!duplicate || !repeated) return unavailable('This revision has no captured duplicate evidence.');
      const first = steps.find(s => s.source.offset === duplicate.kept_offset);
      const tail = steps.at(-1);
      const confirmed = snapshot.status === 'verified' && !repeated.corrected_update_emitted;
      const text = `${duplicate.event_id} appears at offsets ${duplicate.kept_offset} and ${duplicate.repeat_offset}. At the repeat, the faulty balance was ${repeated.faulty_output.value.available_units}; the reference expected ${repeated.expected_units}. ${confirmed ? 'The verified corrected stream emitted no additional record at that step.' : 'Corrected suppression requires the completed verification capture.'}${tail ? ` The latest captured faulty and expected balances are ${tail.faulty_output.value.available_units} and ${tail.expected_units}.` : ''}`;
      return result('duplicate', prior === 'duplicate' ? `${text} Reconciliation counts only the first occurrence of each SKU and event ID in Kafka partition order.` : text, [link(repeated, 'Inspect repeated event'), ...(first ? [link(first, 'Inspect original event')] : [])]);
    }
    return unavailable('The selected capture does not support that question. Ask about the discrepancy, selected Kafka record, captured SQL, downstream impact, or replay.');
  },
};

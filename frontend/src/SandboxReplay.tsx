import { useEffect, useRef, useState } from 'react';
import { Button, Checkbox, CodeSnippet, InlineNotification, Layer, Modal, Tag } from '@carbon/react';
import { z } from 'zod';
import type { Snapshot } from './api';
import { utc } from './EvidenceViews';

const states = {
  proposed: 'Proposed', awaiting_authorization: 'Awaiting authorization', authorized: 'Authorized',
  executing: 'Executing', reconciling: 'Reconciling', verified: 'Verified',
  verification_failed: 'Verification failed', execution_failed: 'Execution failed', stopped: 'Stopped',
} as const;
const pair = z.object({ faulty: z.string(), deduplicated: z.string() });
const topics = z.object({ input: z.string(), output: z.string() });
const variant = z.object({
  flink_job_id: z.string(), flink_job_state: z.string(), input_end_offset: z.number().int(),
  output_topic: z.string(), sql_sha256: z.string(),
  output_records: z.array(z.object({ partition: z.number(), offset: z.number(),
    value: z.object({ available_units: z.number(), applied_events: z.number() }) })).min(1),
});
const schema = z.object({
  proposal: z.object({
    id: z.string(), execution_id: z.string(), version: z.number(), run_id: z.string(), revision: z.number(),
    scope: z.literal('local-apache-flink-bounded-replay'), topics: z.object({ faulty: topics, deduplicated: topics }),
    sql: pair, sql_sha256: pair, fixture: z.string(), fixture_sha256: z.string(),
    expected: z.object({ input_records_per_variant: z.number(), faulty: z.number(), deduplicated: z.number() }),
    evidence: z.object({ capture: z.string(), historical_replay: z.string(), duplicate_offsets: z.array(z.object({
      event_id: z.string(), kept_offset: z.number(), repeat_offset: z.number(),
    })) }),
    risks: z.array(z.string()), limitations: z.array(z.string()),
  }),
  state: z.enum(['proposed', 'awaiting_authorization', 'authorized', 'executing', 'reconciling',
    'verified', 'verification_failed', 'execution_failed', 'stopped']),
  binding: z.string(), review: z.string().nullable(), authorization: z.string().nullable(),
  expires_at_unix: z.number().nullable(), started_at: z.string().nullable(), completed_at: z.string().nullable(),
  detail: z.string(), stop_requested: z.boolean(),
  jobs: z.record(z.string(), z.object({ id: z.string(), state: z.string() })),
  events: z.array(z.object({ at: z.string(), state: z.string(), detail: z.string() })),
  receipt: z.object({ run_id: z.string(), status: z.literal('verified'),
    variants: z.object({ faulty: variant, deduplicated: variant }) }).nullable(),
});
type Review = z.infer<typeof schema>;
type Operation = 'review' | 'authorize' | 'execute' | 'stop' | 'reconcile';

const difficult: Record<string, string> = {
  stale_evidence: 'Load the latest verified capture and prepare a new proposal.',
  proposal_modified: 'The proposal no longer matches the approved binding. Prepare a new proposal.',
  authorization_expired: 'The five-minute authorization expired. Prepare and review a new proposal.',
  authorization_consumed: 'This authorization already dispatched a replay. Inspect its existing result.',
  reconciliation_required: 'An earlier replay still needs reconciliation. Resolve its status before starting another.',
  reconciliation_unavailable: 'The worker is already reconciling or this execution has reached a terminal state.',
  stop_unavailable: 'The execution is already past its stoppable phase. Inspect the current status.',
};

async function request(path: string, body?: object, signal?: AbortSignal) {
  const response = await fetch('/api/sandbox/proposals' + path, body === undefined ? { signal, cache: 'no-store' } : {
    method: 'POST', signal, headers: { 'Content-Type': 'application/json', 'X-Workbench-Intent': 'operator-sandbox' },
    body: JSON.stringify(body),
  });
  const data = await response.json();
  if (!response.ok) throw new Error(data.error);
  return schema.parse(data);
}

export function SandboxReplay({ snapshot }: { snapshot: Snapshot }) {
  const [review, setReview] = useState<Review>();
  const [pending, setPending] = useState(false);
  const [modal, setModal] = useState(false);
  const [confirmed, setConfirmed] = useState(false);
  const [error, setError] = useState<string>();
  const idempotency = useRef('');
  const active = review?.state === 'executing' || review?.state === 'reconciling';
  const id = review?.proposal.id;
  const storageKey = 'workbench:sandbox-proposal';

  useEffect(() => {
    const previous = sessionStorage.getItem(storageKey);
    if (!previous) return;
    const controller = new AbortController();
    void request('/' + encodeURIComponent(previous), undefined, controller.signal).then(setReview).catch(() => {});
    return () => controller.abort();
  }, []);
  useEffect(() => {
    if (!id || !active) return;
    const controller = new AbortController();
    let timer: ReturnType<typeof setTimeout>;
    const refresh = async () => {
      try {
        const state = await request('/' + id, undefined, controller.signal);
        if (!controller.signal.aborted) setReview(state);
        if (state.state !== 'executing' && state.state !== 'reconciling') return;
      } catch {
        if (!controller.signal.aborted) setError('Execution status is unavailable. The ledger is retained. Do not create a second execution.');
      }
      if (!controller.signal.aborted) timer = setTimeout(() => void refresh(), 1000);
    };
    timer = setTimeout(() => void refresh(), 700);
    return () => { controller.abort(); clearTimeout(timer); };
  }, [id, active]);

  const perform = async (path: string, body: object) => {
    setPending(true);
    setError(undefined);
    try {
      const result = await request(path, body);
      setReview(result);
      sessionStorage.setItem(storageKey, result.proposal.id);
      return result;
    } catch (failure) {
      const code = failure instanceof Error ? failure.message : '';
      setError(difficult[code] ?? 'The sandbox request did not complete. Check the current capture and reload the proposal before retrying.');
      return undefined;
    } finally { setPending(false); }
  };
  const act = (action: Operation, body: object) => perform('/' + id + '/' + action, body);
  const plan = review?.proposal;

  return <Layer as="section" className="surface detail-panel sandbox-panel" aria-labelledby="sandbox-heading">
    <div className="section-heading"><div><h2 id="sandbox-heading" tabIndex={-1}>Authorize a new bounded replay</h2>
      <p>Local sandbox only · fixed inventory fixture · separate from historical validation</p></div>
      {review && <Tag type={review.state === 'verified' ? 'green' : review.state.endsWith('failed') ? 'red' : 'blue'} size="sm">{states[review.state]}</Tag>}
    </div>
    {error && <InlineNotification kind="error" title="Sandbox request" subtitle={error} lowContrast hideCloseButton />}
    {review && <p className="sandbox-status" role="status">{review.detail}</p>}
    {plan ? <>
      <dl className="topology-details"><dt>Proposal</dt><dd className="mono">{plan.id} · v{plan.version}</dd>
        <dt>Evidence</dt><dd className="mono">{plan.run_id} · r{plan.revision}</dd>
        <dt>Expected</dt><dd>{plan.expected.faulty} faulty / {plan.expected.deduplicated} corrected · {plan.expected.input_records_per_variant} input records per variant</dd>
        <dt>Execution scope</dt><dd>Local Apache Flink batch and four newly reserved Kafka topics</dd>
      </dl>
      {plan.evidence.duplicate_offsets.length > 0 && <p className="sandbox-evidence">
        {plan.evidence.duplicate_offsets.map(item => <span key={item.repeat_offset}>{item.event_id} original {item.kept_offset}, repeated {item.repeat_offset}. </span>)}
        Historical comparison <code>{plan.evidence.historical_replay}</code>.
      </p>}
      <details><summary>Exact approved inputs, SQL, and scope</summary>
        <dl className="metadata-list"><dt>Proposal binding</dt><dd className="mono">{review.binding}</dd>
          <dt>Fixture SHA-256</dt><dd className="mono">{plan.fixture_sha256}</dd></dl>
        <CodeSnippet type="multi" copyButtonDescription="Copy proposed fixture">{plan.fixture}</CodeSnippet>
        {(['faulty', 'deduplicated'] as const).map(branch => <div key={branch} className="sandbox-sql">
          <h3>{branch === 'faulty' ? 'Current bounded SQL' : 'Proposed bounded SQL'}</h3>
          <p className="muted mono">{plan.sql_sha256[branch]}</p>
          <p className="muted">{plan.topics[branch].input} → {plan.topics[branch].output}</p>
          <CodeSnippet type="multi" copyButtonDescription="Copy exact proposed SQL">{plan.sql[branch]}</CodeSnippet>
        </div>)}
      </details>
      <ul className="limitations-list">{[...plan.risks, ...plan.limitations].map(item => <li key={item}>{item}</li>)}</ul>
      {(review.authorization || review.started_at) && <dl className="topology-details">
        <dt>Authorization</dt><dd className="mono">{review.authorization}</dd>
        {review.state === 'authorized' && review.expires_at_unix && <><dt>Expires</dt><dd>{utc(review.expires_at_unix * 1000)}</dd></>}
        {review.started_at && <><dt>Dispatched</dt><dd>{utc(review.started_at)}</dd></>}
        {review.completed_at && <><dt>Completed</dt><dd>{utc(review.completed_at)}</dd></>}
      </dl>}
      {Object.entries(review.jobs).map(([branch, job]) =>
        <p key={branch} className="job-meta"><strong>{branch}</strong> {job.state} <code>{job.id}</code></p>)}
      {review.receipt && <section className="sandbox-receipt" aria-label="New verification receipt">
        <h3>New sandbox verification receipt</h3><p className="mono">{review.receipt.run_id}</p>
        <table><caption>Verified actual Kafka outputs</caption><thead><tr><th>Branch</th><th>Expected</th><th>Actual</th><th>Input count</th></tr></thead><tbody>
          {(['faulty', 'deduplicated'] as const).map(name => {
            const branch = review.receipt!.variants[name];
            return <tr key={name}><th scope="row">{name}</th><td>{plan.expected[name]}</td>
              <td>{branch.output_records[0].value.available_units}</td><td>{branch.input_end_offset}</td></tr>;
          })}
        </tbody></table>
        <details><summary>Output coordinates and executed SQL hashes</summary>
          {Object.entries(review.receipt.variants).map(([branch, item]) => <dl className="metadata-list" key={branch}>
            <dt>{branch} Flink job ID</dt><dd className="mono">{item.flink_job_id}</dd>
            <dt>Kafka output</dt><dd className="mono">{item.output_topic} · partition {item.output_records[0].partition}, offset {item.output_records[0].offset}</dd>
            <dt>Executed SQL SHA-256</dt><dd className="mono">{item.sql_sha256}</dd>
          </dl>)}
        </details>
      </section>}
      <div className="sandbox-controls">
        {['proposed', 'awaiting_authorization'].includes(review.state) && <Button size="sm" disabled={pending} onClick={async () => {
          if (await act('review', { binding: review.binding })) { setConfirmed(false); setModal(true); }
        }}>Review authorization</Button>}
        {review.state === 'authorized' && <Button size="sm" disabled={pending} onClick={() => {
          idempotency.current ||= crypto.randomUUID();
          void act('execute', { binding: review.binding, authorization: review.authorization, key: idempotency.current });
        }}>Execute authorized replay</Button>}
        {review.state === 'executing' && <Button kind="tertiary" size="sm" disabled={pending || review.stop_requested} onClick={() => void act('stop', {})}>Request stop</Button>}
        {active && <Button kind="ghost" size="sm" disabled={pending} onClick={() => void act('reconcile', {})}>Reconcile reserved resources</Button>}
        {!active && !['proposed', 'awaiting_authorization'].includes(review.state) && <Button kind="ghost" size="sm" disabled={pending} onClick={() => {
          idempotency.current = '';
          void perform('', { run_id: snapshot.run_id, revision: snapshot.revision });
        }}>Prepare another proposal</Button>}
      </div>
      <Modal open={modal} modalHeading="Authorize this exact local replay" primaryButtonText="Authorize once"
        secondaryButtonText="Cancel" primaryButtonDisabled={!confirmed || pending}
        onRequestClose={() => setModal(false)} onRequestSubmit={async () => {
          if (await act('authorize', { binding: review.binding, challenge: review.review, confirmed })) setModal(false);
        }}>
        <p>{plan.id} · v{plan.version} · {plan.run_id} r{plan.revision}</p>
        <p>This authorization expires in five minutes. It permits one execution of the reviewed SQL and fixture against the reserved local topics.</p>
        {error && <p role="alert">{error}</p>}
        <Checkbox id="confirm-proposal" labelText="I reviewed the exact SQL, fixture, and local execution scope."
          checked={confirmed} onChange={(_, data) => setConfirmed(data.checked)} />
      </Modal>
    </> : <Button size="sm" disabled={pending || snapshot.status !== 'verified'} onClick={() =>
      void perform('', { run_id: snapshot.run_id, revision: snapshot.revision })}>Prepare sandbox proposal</Button>}
  </Layer>;
}

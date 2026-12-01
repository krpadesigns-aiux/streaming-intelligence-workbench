import { Button, Layer, Tag } from '@carbon/react';
import { ArrowRight, DataBase, Flow, WarningAltFilled } from '@carbon/react/icons';
import { recordKey, type Replay, type Snapshot, type Step } from './api';
import { Comparison, utc } from './EvidenceViews';

export type Resource = 'input' | 'faulty' | 'deduplicated' | 'faulty-output' | 'corrected-output' | 'downstream';
export const resourceNames: Record<Resource, string> = {
  input: 'Kafka input', faulty: 'Faulty Flink', deduplicated: 'Corrected Flink',
  'faulty-output': 'Faulty Kafka output', 'corrected-output': 'Corrected Kafka output', downstream: 'Synthetic downstream consumer',
};

export function InventoryChart({ snapshot, selected, onSelect }: { snapshot: Snapshot; selected?: Step; onSelect: (step: Step) => void }) {
  const steps = snapshot.reconciliation.steps;
  if (!steps.length) return null;
  const balances = steps.flatMap(step => [step.faulty_output.value.available_units, step.corrected_output.value.available_units]);
  const low = Math.floor(Math.min(...balances) / 10) * 10 - 10;
  const high = Math.ceil(Math.max(...balances) / 10) * 10 + 10;
  const x = (index: number) => 60 + 580 * index / Math.max(steps.length - 1, 1);
  const y = (value: number) => 135 - 115 * (value - low) / (high - low);
  const path = (branch: 'faulty_output' | 'corrected_output') => steps.map((step, index) =>
    `${index ? 'H' : 'M'}${x(index)} ${index ? 'V' : ''}${y(step[branch].value.available_units)}`).join(' ');
  return <Layer as="section" className="surface chart-panel" aria-labelledby="chart-heading">
    <div className="section-heading"><div><h2 id="chart-heading">Inventory by Kafka offset</h2><p>Continuous capture · values are balances after each input</p></div></div>
    <div className="chart-legend"><span className="faulty-line">Faulty</span><span className="corrected-line">Corrected</span><span>○ Carried forward</span></div>
    <svg viewBox="0 0 690 170" role="img" aria-label="Step chart of faulty and corrected inventory balances. Exact values are listed in the event timeline.">
      {[low, (low + high) / 2, high].map(tick => <g key={tick}><line x1="58" x2="655" y1={y(tick)} y2={y(tick)} className="chart-grid" /><text x="47" y={y(tick) + 4} textAnchor="end">{tick}</text></g>)}
      {steps.map((step, index) => {
        const duplicate = snapshot.duplicate_evidence.some(item => item.repeat_offset === step.source.offset);
        const active = selected === step;
        return <g key={recordKey(snapshot, step)}>
          {(duplicate || active) && <line className={duplicate ? 'chart-duplicate' : 'chart-selection'} x1={x(index)} x2={x(index)} y1="13" y2="139" />}
          <text x={x(index)} y="158" textAnchor="middle">{step.source.offset}{duplicate ? ' · repeat' : ''}</text>
        </g>;
      })}
      <path d={path('faulty_output')} className="chart-faulty" />
      <path d={path('corrected_output')} className="chart-corrected" />
      {steps.map((step, index) => <g key={recordKey(snapshot, step)}>
        <circle className="chart-faulty-point" cx={x(index)} cy={y(step.faulty_output.value.available_units)} r="4" />
        <circle className={`chart-corrected-point${step.corrected_update_emitted ? '' : ' carried-point'}`} cx={x(index)} cy={y(step.corrected_output.value.available_units)} r="5" />
        <rect x={x(index) - 22} y="10" width="44" height="147" fill="transparent" onClick={() => onSelect(step)} className="chart-hit" />
      </g>)}
    </svg>
    <div className="chart-offsets" aria-label="Select chart offset">{steps.map(step =>
      <button type="button" key={recordKey(snapshot, step)} aria-pressed={selected === step}
        aria-label={`Chart offset ${step.source.offset}, ${step.source.value.event_id}`} onClick={() => onSelect(step)}>{step.source.offset}</button>)}</div>
    {selected && <p className="chart-detail">Offset {selected.source.offset} · {utc(selected.source.kafka_timestamp_ms)} · corrected {selected.corrected_update_emitted ? 'output emitted' : 'balance carried forward'}</p>}
  </Layer>;
}

export function Topology({ snapshot, resource, onSelect }: { snapshot: Snapshot; resource: Resource; onSelect: (value: Resource) => void }) {
  const jobs = snapshot.pipelines;
  const labels: Record<Resource, string> = {
    input: jobs.faulty.input_topic, faulty: 'Sum all events', deduplicated: 'Keep first event per ID',
    'faulty-output': jobs.faulty.output_topic, 'corrected-output': jobs.deduplicated.output_topic,
    downstream: snapshot.downstream_dependencies.map(item => item.id).join(', ') || 'Unavailable',
  };
  const node = (key: Resource) => <button type="button" className={`resource-node${key === 'downstream' ? ' illustrative' : ''}`}
    aria-pressed={resource === key} onClick={() => onSelect(key)}><strong>{resourceNames[key]}</strong><span>{labels[key].length > 39 ? `…${labels[key].slice(-33)}` : labels[key]}</span></button>;
  const job = resource === 'deduplicated' || resource === 'corrected-output' ? jobs.deduplicated : jobs.faulty;
  return <Layer as="section" className="surface detail-panel" aria-labelledby="topology-heading">
    <div className="section-heading"><div><h2 id="topology-heading">Captured topology</h2><p>Kafka → Flink → Kafka. Dashed boundary indicates an illustrative consumer.</p></div></div>
    <div className="topology">
      {node('input')}
      <div className="topology-branches">
        <div><ArrowRight size={16} aria-hidden />{node('faulty')}<ArrowRight size={16} aria-hidden />{node('faulty-output')}</div>
        <div><ArrowRight size={16} aria-hidden />{node('deduplicated')}<ArrowRight size={16} aria-hidden />{node('corrected-output')}</div>
      </div>
      {snapshot.downstream_dependencies.length > 0 && node('downstream')}
    </div>
    <dl className="topology-details"><dt>Selected resource</dt><dd>{resourceNames[resource]}</dd><dt>Identifier or logic</dt><dd>{labels[resource]}</dd>
      {resource === 'downstream' ? <><dt>Provenance</dt><dd>Synthetic dependency. Downstream impact was not measured.</dd></> :
        resource === 'input' ? <><dt>Captured records</dt><dd>{snapshot.metrics.source_records_captured} across the verified fixture</dd></> :
        <><dt>Flink job</dt><dd className="mono">{job.flink_job_id}</dd><dt>Job state at capture</dt><dd>{job.flink_state}</dd></>}
    </dl>
  </Layer>;
}

export function Overview({ snapshot, onInvestigate, onPipelines }: { snapshot: Snapshot; onInvestigate: () => void; onPipelines: () => void }) {
  const latest = snapshot.reconciliation.steps.at(-1);
  const incident = snapshot.reconciliation.incidents.at(-1);
  return <div className="detail-stack">
    <Layer as="section" className="surface overview-comparison">
      <div className="section-heading"><div><h2>Inventory reconciliation</h2><p>Deterministic check against the continuous capture</p></div>
        {incident && <Tag type="red" size="sm">Mismatch detected</Tag>}</div>
      {latest ? <Comparison entry={latest} snapshot={snapshot} /> : <p className="empty-block">No output records in this capture.</p>}
    </Layer>
    {incident && <section className="finding overview-finding"><WarningAltFilled size={20} /><div><h2>Inventory balance discrepancy</h2>
      <p>{incident.sku} · {Math.abs(incident.gap_units)}-unit gap in the selected capture</p></div>
      <Button size="sm" renderIcon={ArrowRight} onClick={onInvestigate}>Open investigation</Button></section>}
    <Layer as="section" className="surface detail-panel">
      <div className="section-heading"><div className="icon-heading"><Flow size={19} /><div><h2>Pipeline resources</h2><p>Verified assets and states recorded at capture</p></div></div>
        <Button kind="tertiary" size="sm" onClick={onPipelines}>Explore pipelines</Button></div>
      <div className="overview-jobs">{Object.entries(snapshot.pipelines).map(([branch, job]) =>
        <div key={branch}><strong>{branch === 'faulty' ? 'Faulty baseline' : 'Corrected deduplication'}</strong><Tag size="sm" type="gray">{job.flink_state}</Tag><code>{job.output_topic}</code></div>)}</div>
      <p className="job-meta"><DataBase size={16} />{snapshot.pipelines.faulty.input_topic}</p>
    </Layer>
    <Layer as="section" className="surface detail-panel"><h2>Capture provenance</h2>
      <dl className="topology-details"><dt>Capture ID</dt><dd className="mono">{snapshot.run_id}</dd><dt>Captured at</dt><dd>{utc(snapshot.provenance.captured_at)}</dd>
      <dt>Latest input record</dt><dd>{snapshot.provenance.last_input_kafka_timestamp_ms == null ? 'Unavailable' : utc(snapshot.provenance.last_input_kafka_timestamp_ms)}</dd>
      <dt>Sources</dt><dd>{snapshot.provenance.read_from.join(' · ')}</dd></dl></Layer>
  </div>;
}

export function CaptureActivity({ snapshot, replay, onInvestigate, onReplay }: { snapshot: Snapshot; replay?: Replay; onInvestigate: () => void; onReplay: () => void }) {
  return <Layer as="section" className="surface detail-panel"><h2>Recorded evidence</h2><p className="muted">Capture and verification records from the local sandbox.</p>
    <ul className="activity-list">
      <li><div><strong>Continuous capture {snapshot.status === 'verified' ? 'verified' : snapshot.status}</strong><p>{utc(snapshot.provenance.captured_at)} · {snapshot.run_id}</p></div>
        <Button kind="ghost" size="sm" onClick={onInvestigate}>Open capture</Button></li>
      {snapshot.reconciliation.incidents.map(item => <li key={item.id}><div><strong>Deterministic discrepancy observed</strong><p>{utc(item.detected_at)} · offset {item.source_offset} · {item.gap_units} units</p></div></li>)}
      {replay && <li><div><strong>Historical bounded replay verified</strong><p>{replay.run_id} · completion time unavailable through the replay API</p></div>
        <Button kind="ghost" size="sm" onClick={onReplay}>Open replay</Button></li>}
    </ul>
  </Layer>;
}

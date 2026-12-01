import { useState } from 'react';
import { Button, CodeSnippet, DataTable, Layer, RadioButton, RadioButtonGroup, Tag } from '@carbon/react';
import { Compare, DataBase, Information, MisuseOutline } from '@carbon/react/icons';
import { recordKey, type Pipeline, type Replay, type Snapshot, type Step } from './api';

const timeFormat = new Intl.DateTimeFormat('en-US', { timeZone: 'UTC', dateStyle: 'medium', timeStyle: 'medium' });
export const utc = (value: string | number) => `${timeFormat.format(new Date(value))} UTC`;
export const signed = (value: number) => value < 0 ? `−${Math.abs(value)}` : value > 0 ? `+${value}` : '0';

export function Comparison({ entry, snapshot }: { entry: Step; snapshot: Snapshot }) {
  const items = [
    { label: 'Observed balance', value: entry.faulty_output.value.available_units, meta: `Faulty · ${snapshot.metrics.faulty_updates_captured} Kafka updates`, kind: '' },
    { label: 'Expected balance', value: entry.expected_units, meta: `Reference · corrected ${entry.corrected_output.value.available_units} from ${snapshot.metrics.corrected_updates_captured} updates`, kind: 'reference' },
    { label: 'Discrepancy', value: signed(entry.faulty_gap_units), meta: 'Observed minus expected', kind: entry.faulty_gap_units ? 'discrepancy' : '' },
  ];
  return <div className="metrics" aria-label="Latest continuous balance comparison">
    {items.map(item => <div className="metric" key={item.label}>
      <div className="metric-label">{item.label}</div>
      <div className={`metric-number ${item.kind}`}>{item.value}<span> units</span></div>
      <div className="metric-meta">{item.meta}</div>
    </div>)}
  </div>;
}

const headers = [
  { key: 'event', header: 'Kafka record' }, { key: 'delta', header: 'Delta' }, { key: 'faulty', header: 'Observed' },
  { key: 'corrected', header: 'Corrected' }, { key: 'finding', header: 'Finding' },
];

export function EventTimeline({ snapshot, selected, onSelect }: { snapshot: Snapshot; selected?: Step; onSelect: (entry: Step) => void }) {
  const entries = snapshot.reconciliation.steps;
  const rows = entries.map(entry => {
    const duplicate = snapshot.duplicate_evidence.some(item => item.repeat_offset === entry.source.offset);
    return {
      id: recordKey(snapshot, entry), event: entry.source.value.event_id, delta: signed(entry.source.value.quantity_delta),
      faulty: entry.faulty_output.value.available_units, corrected: entry.corrected_output.value.available_units,
      finding: duplicate ? 'Duplicate' : 'Applied',
    };
  });
  return <section aria-labelledby="timeline-heading" className="evidence-section">
    <div className="section-heading">
      <div><h2 id="timeline-heading">Event timeline</h2><p>Kafka input order · partition {entries[0]?.source.partition ?? 'unavailable'}</p></div>
      <Tag size="sm" type="gray">{entries.length} records</Tag>
    </div>
    {!entries.length ? <div className="empty-block">No Kafka records have been captured for this revision.</div> :
      <div className="table-scroll">
        <DataTable rows={rows} headers={headers} size="sm">
          {({ rows: rendered, headers: columns, getTableProps, getHeaderProps }) => <DataTable.Table {...getTableProps()} aria-label="Kafka event timeline">
            <DataTable.TableHead><DataTable.TableRow>{columns.map(column => {
              const { key, ...props } = getHeaderProps({ header: column });
              return <DataTable.TableHeader key={key} {...props}>{column.header}</DataTable.TableHeader>;
            })}</DataTable.TableRow></DataTable.TableHead>
            <DataTable.TableBody>{rendered.map(row => {
              const entry = entries.find(item => recordKey(snapshot, item) === row.id)!;
              const active = selected && recordKey(snapshot, selected) === row.id;
              return <DataTable.TableRow key={row.id} className={active ? 'record-selected' : undefined}>
                {row.cells.map((cell, index) => <DataTable.TableCell key={cell.id}>
                  {index === 0 ? <button type="button" className="record-button" aria-pressed={!!active}
                    aria-label={`Inspect ${cell.value}, offset ${entry.source.offset}`} onClick={() => onSelect(entry)}>
                    <strong>{cell.value}</strong><span>offset {entry.source.offset}</span>
                  </button> : index === 4 ? <Tag size="sm" type={cell.value === 'Duplicate' ? 'red' : 'gray'}>{cell.value}</Tag> :
                    index === 3 && !entry.corrected_update_emitted ? <span>{cell.value} <small className="carry">carried</small></span> : cell.value}
                </DataTable.TableCell>)}
              </DataTable.TableRow>;
            })}</DataTable.TableBody>
          </DataTable.Table>}
        </DataTable>
      </div>}
  </section>;
}

export function RecordInspector({ snapshot, entry, onSelect }: { snapshot: Snapshot; entry?: Step; onSelect: (entry: Step) => void }) {
  const [showJson, setShowJson] = useState(false);
  const duplicate = snapshot.duplicate_evidence.find(item => [item.repeat_offset, item.kept_offset].includes(entry?.source.offset ?? -1));
  const first = snapshot.reconciliation.steps.find(s => s.source.offset === duplicate?.kept_offset);
  const repeat = snapshot.reconciliation.steps.find(s => s.source.offset === duplicate?.repeat_offset);
  return <Layer as="section" className="inspector surface" aria-labelledby="record-inspector">
    <div className="section-heading"><div className="icon-heading"><DataBase size={18} /><div>
      <h2 id="record-inspector" tabIndex={-1}>Kafka record inspector</h2>
      <p>{entry ? `${entry.source.value.event_id} · partition ${entry.source.partition}, offset ${entry.source.offset}` : 'Select a record from the timeline.'}</p>
    </div></div>
    {entry && <Button size="sm" kind="ghost" aria-expanded={showJson} onClick={() => setShowJson(open => !open)}>{showJson ? 'Hide captured JSON' : 'Captured JSON'}</Button>}</div>
    {entry && <><dl className="record-metadata"><div><dt>Input topic</dt><dd className="mono">{snapshot.pipelines.faulty.input_topic}</dd></div>
      <div><dt>Payload event time</dt><dd>{utc(entry.source.value.event_time)}</dd></div>
      <div><dt>Kafka record time</dt><dd>{utc(entry.source.kafka_timestamp_ms)}</dd></div></dl>
      {first && repeat && <div className="record-comparison">
        {[{ label: 'Original event', item: first }, { label: 'Duplicate event', item: repeat }].map(({ label, item }) =>
          <button key={recordKey(snapshot, item)} type="button" className="compare-record" aria-pressed={recordKey(snapshot, entry) === recordKey(snapshot, item)}
            onClick={() => onSelect(item)}>
            <span>{label}</span><strong>{item.source.value.event_id}</strong>
            <small>Offset {item.source.offset} · {signed(item.source.value.quantity_delta)} units</small>
          </button>)}
      </div>}
      {showJson && <div className="json-block">
        <CodeSnippet type="multi" copyButtonDescription="Copy captured JSON">{JSON.stringify(entry.source.value, null, 2)}</CodeSnippet>
        <p className="muted">Parsed capture. Broker value bytes and headers are unavailable.</p>
      </div>}
    </>}
  </Layer>;
}

export function Impact({ snapshot }: { snapshot: Snapshot }) {
  return <Layer as="section" className="surface detail-panel">
    <div className="section-heading"><div><h2 id="downstream-impact" tabIndex={-1}>Potential downstream impact</h2><p>Dependency evidence for this capture</p></div></div>
    {snapshot.downstream_dependencies.length ? <ul className="dependency-list">{snapshot.downstream_dependencies.map(item =>
      <li key={item.id}><DataBase size={20} /><div><strong>{item.id}</strong><p>{item.description}</p></div>
        <Tag type={item.synthetic ? 'purple' : 'gray'} size="sm">{item.synthetic ? 'Synthetic dependency' : 'Captured dependency'}</Tag></li>)}</ul>
      : <p>No downstream dependency evidence was captured.</p>}
    <div className="inline-note"><Information size={18} /><p>The inventory gap is observed through reconciliation. No downstream impact was measured in this run.</p></div>
  </Layer>;
}

function SqlChanges({ before, after }: { before: string; after: string }) {
  const statement = (sql: string) => sql.slice(sql.lastIndexOf('INSERT INTO')).split('\n').slice(1).filter(line => line.trim());
  const baseline = statement(before);
  const corrected = statement(after);
  return <div className="sql-changes" aria-label="Processing logic differences">
    <h3>Processing logic changes</h3>
    <p className="muted">Query excerpt with target names omitted. Exact executed SQL follows.</p>
    <pre tabIndex={0} aria-label="Added and removed SQL lines"><code>
      {baseline.filter(line => !corrected.includes(line)).map(line => <span className="sql-removed" key={line}>− {line}{'\n'}</span>)}
      {corrected.filter(line => !baseline.includes(line)).map(line => <span className="sql-added" key={line}>+ {line}{'\n'}</span>)}
    </code></pre>
  </div>;
}

export function Resolution({ snapshot, replay, replayError, pipeline, onPipeline }: {
  snapshot: Snapshot; replay?: Replay; replayError: boolean; pipeline: Pipeline; onPipeline: (pipeline: Pipeline) => void;
}) {
  const [remediation, setRemediation] = useState(snapshot.remediation_candidates[0]?.id ?? 'future');
  const candidate = snapshot.remediation_candidates.find(item => item.id === remediation);
  return <div className="detail-stack">
    <Layer as="section" className="surface detail-panel">
      <div className="section-heading"><div className="icon-heading"><Compare size={20} /><div>
        <h2 id="sql-comparison" tabIndex={-1}>Captured Flink SQL</h2><p>Executed statements · continuous processing</p>
      </div></div></div>
      <div className="sql-switch" aria-label="SQL context for assistant">
        <span>Assistant SQL context</span>{(['faulty', 'deduplicated'] as const).map(key =>
          <Button key={key} size="sm" kind={pipeline === key ? 'primary' : 'tertiary'} aria-pressed={pipeline === key}
            onClick={() => onPipeline(key)}>{key === 'faulty' ? 'Faulty baseline' : 'Corrected'}</Button>)}
      </div>
      <SqlChanges before={snapshot.pipelines.faulty.sql} after={snapshot.pipelines.deduplicated.sql} />
      <div className="sql-pair">
        {(['faulty', 'deduplicated'] as const).map(key => {
          const job = snapshot.pipelines[key];
          const insert = job.sql.slice(Math.max(0, job.sql.lastIndexOf('INSERT INTO')));
          return <div key={key} className="sql-column">
            <h3>{key === 'faulty' ? 'Faulty baseline' : 'Corrected deduplication'}</h3>
            <pre tabIndex={0} aria-label={`${key} SQL insert`}><code>{insert}</code></pre>
            <p className="muted mono">SHA-256 {job.sql_sha256.slice(0, 12)}…</p>
            <details><summary>Full statement and job details</summary>
              <dl className="metadata-list"><dt>Job ID</dt><dd>{job.flink_job_id}</dd><dt>Job state as of capture</dt><dd>{job.flink_state}</dd>
                <dt>Output topic</dt><dd>{job.output_topic}</dd><dt>SHA-256</dt><dd>{job.sql_sha256}</dd></dl>
              <CodeSnippet type="multi" copyButtonDescription="Copy captured SQL">{job.sql}</CodeSnippet>
            </details>
          </div>;
        })}
      </div>
    </Layer>
    <Layer as="section" className="surface detail-panel">
      <div className="section-heading"><div><h2>Remediation options</h2><p>Validation scope and tradeoffs</p></div></div>
      <RadioButtonGroup name="remediation" legendText="Compare remediation alternatives" orientation="vertical"
        valueSelected={remediation} onChange={value => setRemediation(String(value))}>
        {[...snapshot.remediation_candidates, { id: 'future', description: 'Event-time or versioned deduplication' }].map(option =>
          <RadioButton key={option.id} id={`remediation-${option.id}`} value={option.id} labelText={option.description} />)}
      </RadioButtonGroup>
      <div className="inline-note" aria-live="polite"><Information size={18} /><div>
        <strong>{candidate ? 'Prior validation' : 'Future option · unavailable'}</strong>
        <p>{candidate ? candidate.validation : 'Requires a lateness rule, identity versioning, state retention and recovery tests.'}</p>
        {candidate && <p>{candidate.id.includes('bounded') ? 'Reproducible fixture comparison with bounded inputs.' : 'Processing-time first-seen deduplication. Identity state has no TTL for this demo.'}</p>}
      </div></div>
    </Layer>
    <Layer as="section" className="surface detail-panel">
      <div className="section-heading"><div><h2 id="historical-replay" tabIndex={-1}>Historical bounded replay</h2><p>Original fixture · four input records</p></div>
        {replay && <Tag type="green" size="sm">Verified archive</Tag>}</div>
      {replay ? <>
        <div className="replay-values">{Object.entries(replay.variants).map(([key, variant]) =>
          <div key={key}><span>{key === 'faulty' ? 'Faulty replay' : 'Corrected replay'}</span>
            <strong>{variant.output_records[0].value.available_units} <small>units</small></strong>
            <p>{variant.output_records[0].value.applied_events} applied events</p></div>)}</div>
        <details><summary>Replay provenance</summary><p>{replay.execution_mode}</p><dl className="metadata-list">
          <dt>Replay ID</dt><dd>{replay.run_id}</dd><dt>Fixture SHA-256</dt><dd>{replay.fixture_sha256}</dd>
          {Object.entries(replay.variants).map(([key, variant]) => <div key={key}><dt>{key} job and output location</dt>
            <dd>{variant.flink_job_id} · {variant.output_topic} · partition {variant.output_records[0].partition}, offset {variant.output_records[0].offset}</dd>
            <dt>{key} SQL SHA-256</dt><dd>{variant.sql_sha256}</dd></div>)}
        </dl></details>
        <div className="inline-note"><Information size={18} /><p>Verified in prior sandbox runs. The continuous capture includes an additional shipment. A newly authorized sandbox replay has its own verification receipt.</p></div>
      </> : <div className="empty-block"><MisuseOutline size={16} /> {replayError ? 'Replay API unavailable.' : 'Matching replay evidence is unavailable.'}</div>}
    </Layer>
    <Layer as="section" className="surface detail-panel">
      <div className="section-heading"><div><h2 id="limitations" tabIndex={-1}>Technical limitations</h2></div></div>
      <ul className="limitations-list">{snapshot.limitations.map(item => <li key={item}>{item}</li>)}</ul>
    </Layer>
  </div>;
}

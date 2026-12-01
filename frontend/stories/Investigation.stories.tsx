import { useState } from 'react';
import type { Meta, StoryObj } from '@storybook/react-vite';
import { Tag } from '@carbon/react';
import capture from '../../evidence/continuous/verification.json';
import bounded from '../../evidence/inventory-dd3b3qlb/verification.json';
import { replaySchema, snapshotSchema, type Step } from '../src/api';
import { AssistantPanel } from '../src/AssistantPanel';
import { deterministicProvider } from '../src/assistant';
import { Comparison, EventTimeline, RecordInspector, Resolution } from '../src/EvidenceViews';
import { InventoryChart, Topology, type Resource } from '../src/CaptureViews';

const snapshot = snapshotSchema.parse(capture);
const replay = replaySchema.parse({ replays: [bounded] }).replays[0];
const steps = snapshot.reconciliation.steps;

const meta = { title: 'Investigation/Verified capture' } satisfies Meta;
export default meta;
type Story = StoryObj<typeof meta>;

function TimelineExample() {
  const [selected, select] = useState<Step>(steps[3]);
  return <>
    <EventTimeline snapshot={snapshot} selected={selected} onSelect={select} />
    <RecordInspector snapshot={snapshot} entry={selected} onSelect={select} />
  </>;
}
export const DuplicateAndInspector: Story = { render: () => <TimelineExample /> };
export const ContinuousComparison: Story = { render: () => <Comparison snapshot={snapshot} entry={steps[4]} /> };
export const CaptureUnavailable: Story = { render: () => <>
  <Tag type="gray">Disconnected</Tag>
  <div className="empty-block" role="status">No streaming evidence is available.</div>
</> };
export const HistoricalValidation: Story = {
  render: () => <Resolution snapshot={snapshot} replay={replay} replayError={false} pipeline="faulty" onPipeline={() => {}} />,
};
export const MissingReplay: Story = {
  render: () => <Resolution snapshot={snapshot} replayError pipeline="faulty" onPipeline={() => {}} />,
};
function AssistantExample() {
  const [current, setCurrent] = useState(snapshot);
  const [open, setOpen] = useState(true);
  const [location, setLocation] = useState('No evidence link selected');
  return <div style={{ maxWidth: '27rem' }}>
    <button type="button" onClick={() => setCurrent({ ...current, revision: current.revision + 1 })}>Simulate loading a newer revision</button>
    <p role="status">{location}</p>
    {open && <AssistantPanel onClose={() => setOpen(false)} focusOnOpen={false}
      provider={deterministicProvider} onNavigate={target => setLocation(target.record ?? target.anchor ?? target.section)}
      context={{ snapshot: current, pipeline: 'faulty', selected: steps[3], replay }} />}
  </div>;
}
export const ContextAndStaleAnswer: Story = { render: () => <AssistantExample /> };

function CaptureExplorerExample() {
  const [resource, setResource] = useState<Resource>('faulty');
  const [selected, setSelected] = useState(steps[3]);
  return <div className="detail-stack">
    <Topology snapshot={snapshot} resource={resource} onSelect={setResource} />
    <InventoryChart snapshot={snapshot} selected={selected} onSelect={setSelected} />
    <EventTimeline snapshot={snapshot} selected={selected} onSelect={setSelected} />
  </div>;
}
export const CaptureExplorer: Story = { render: () => <CaptureExplorerExample /> };

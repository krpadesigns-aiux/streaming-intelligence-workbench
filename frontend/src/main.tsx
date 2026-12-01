import { publicDemo } from './publicDemo';
import { inject, track } from '@vercel/analytics';

function analyticsAllowed() {
  try { return publicDemo && localStorage.getItem('va-disable') !== '1'; }
  catch { return false; }
}

function demoEvent(name: string, properties: Record<string, string> = {}) {
  if (analyticsAllowed()) track(name, properties);
}

if (publicDemo) inject({ beforeSend: event => analyticsAllowed() ? event : null });
import { useEffect, useRef, useState, type CSSProperties } from 'react';
import { createRoot } from 'react-dom/client';
import { Button, Header, HeaderGlobalAction, HeaderGlobalBar, HeaderMenuButton, HeaderName, Layer, SkipToContent,
  SideNav, SideNavItems, SideNavLink, Tab, TabList, TabPanel, TabPanels, Tabs, Tag, Theme } from '@carbon/react';
import { Activity, ArrowRight, ChevronRight, DataBase, Flow, Information, SearchLocate, WarningAltFilled, ChatBot, Dashboard } from '@carbon/react/icons';
import '@carbon/styles/css/styles.css';
import './workbench.css';
import { AssistantPanel } from './AssistantPanel';
import { deterministicProvider, type Target } from './assistant';
import { recordKey, type Pipeline, type Step } from './api';
import { Comparison, EventTimeline, Impact, RecordInspector, Resolution, utc } from './EvidenceViews';
import { SandboxReplay } from './SandboxReplay';
import { useEvidence } from './useEvidence';
import { CaptureActivity, InventoryChart, Overview, Topology, type Resource } from './CaptureViews';

const destinations = [
  { id: 'overview', label: 'Overview', icon: Dashboard },
  { id: 'pipelines', label: 'Pipelines', icon: Flow },
  { id: 'investigations', label: 'Investigations', icon: SearchLocate },
  { id: 'activity', label: 'Activity', icon: Activity },
] as const;
type Destination = typeof destinations[number]['id'];
const sections = ['evidence', 'impact', 'resolution'] as const;
const connectionLabels = { connecting: 'Connecting', connected: 'Feed connected', reconnecting: 'Reconnecting', disconnected: 'Disconnected' };
const desktop = '(min-width: 1024px)';
const wideNavigation = '(min-width: 1200px)';

function App() {
  const data = useEvidence();
  const { pinned, newer, connection, issue, replay, replayError, loadLatest } = data;
  const [section, setSection] = useState<Target['section']>('evidence');
  const [destination, setDestination] = useState<Destination>(() => {
    const requested = location.hash.slice(1);
    return destinations.find(item => item.id === requested)?.id ?? 'investigations';
  });
  const [resource, setResource] = useState<Resource>('faulty');
  const [selection, setSelection] = useState<string>();
  const [pipeline, setPipeline] = useState<Pipeline>('faulty');
  const [assistantOpen, setAssistantOpen] = useState(() => matchMedia(desktop).matches);
  const [assistantWidth, setAssistantWidth] = useState(360);
  const [focusAssistant, setFocusAssistant] = useState(false);
  const [navigationOpen, setNavigationOpen] = useState(false);
  const [desktopNavClosed, setDesktopNavClosed] = useState(false);
  const [wide, setWide] = useState(() => matchMedia(wideNavigation).matches);
  const navigationVisible = wide ? !desktopNavClosed : navigationOpen;
  const assistantToggle = useRef<HTMLButtonElement>(null);
  const steps = pinned?.reconciliation.steps ?? [];
  const duplicate = pinned?.duplicate_evidence[0];
  const repeated = steps.find(entry => entry.source.offset === duplicate?.repeat_offset);
  const selected = pinned ? steps.find(entry => recordKey(pinned, entry) === selection) ?? repeated ?? steps.at(-1) : undefined;
  const latestStep = steps.at(-1);

  const select = (entry: Step) => { if (pinned) setSelection(recordKey(pinned, entry)); };
  const show = (id: Destination) => {
    demoEvent('workbench_destination_open', { destination: id });
    setDestination(id);
    setNavigationOpen(false);
    history.replaceState(null, '', '#' + id);
  };
  const selectResource = (next: Resource) => {
    setResource(next);
    if (next === 'deduplicated' || next === 'corrected-output') setPipeline('deduplicated');
    if (next === 'faulty' || next === 'faulty-output') setPipeline('faulty');
  };
  const navigate = (target: Target) => {
    if (target.record) setSelection(target.record);
    show('investigations');
    demoEvent('workbench_section_open', { section: target.section });
    setSection(target.section);
    setNavigationOpen(false);
    const anchor = target.anchor;
    if (anchor) requestAnimationFrame(() => {
      const destination = document.getElementById(anchor);
      destination?.focus({ preventScroll: true });
      destination?.scrollIntoView({ block: 'nearest' });
    });
  };
  const closeAssistant = () => {
    setAssistantOpen(false);
    setFocusAssistant(false);
    requestAnimationFrame(() => assistantToggle.current?.focus());
  };

  useEffect(() => {
    const media = matchMedia(wideNavigation);
    const update = () => setWide(media.matches);
    media.addEventListener('change', update);
    return () => media.removeEventListener('change', update);
  }, []);

  useEffect(() => {
    if (!assistantOpen) return;
    const escape = (event: KeyboardEvent) => {
      const panel = document.getElementById('assistant-panel');
      if (event.key === 'Escape' && panel && (event.composedPath().includes(panel) || panel.contains(document.activeElement))) {
        event.stopPropagation();
        closeAssistant();
      }
    };
    window.addEventListener('keydown', escape, true);
    return () => window.removeEventListener('keydown', escape, true);
  }, [assistantOpen]);

  return <Theme theme="g10" className="workbench">
    <Theme theme="g100">
      <Header aria-label="Streaming Intelligence Workbench" className="workbench-header">
        <SkipToContent href="#main-content">Skip to workspace</SkipToContent>
        <HeaderMenuButton aria-label="Toggle navigation" aria-controls="investigation-nav" aria-expanded={navigationVisible} isCollapsible
          isActive={navigationOpen && !wide}
          onClick={() => {
            if (wide) setDesktopNavClosed(closed => !closed);
            else setNavigationOpen(open => !open);
          }} />
        <HeaderName href="#main-content" prefix="">Streaming Intelligence Workbench</HeaderName>
        <HeaderGlobalBar>
          <span className="header-environment"><span /> {publicDemo ? "Read-only demo" : "Local sandbox"}</span>
          <HeaderGlobalAction ref={assistantToggle} aria-label={assistantOpen ? 'Close investigation assistant' : 'Open investigation assistant'}
            aria-expanded={assistantOpen} isActive={assistantOpen} tooltipAlignment="end" onClick={() => {
              if (assistantOpen) closeAssistant();
              else { demoEvent('workbench_assistant_open'); setFocusAssistant(true); setAssistantOpen(true); }
            }}><ChatBot size={20} /></HeaderGlobalAction>
        </HeaderGlobalBar>
      </Header>
    </Theme>
    <div style={{ '--assistant-width': `${assistantWidth}px` } as CSSProperties} className={`workspace-grid${assistantOpen ? ' with-assistant' : ''}${desktopNavClosed ? ' desktop-nav-closed' : ''}`}>
      <SideNav id="investigation-nav" expanded isFixedNav isChildOfHeader={false}
        addFocusListeners={false} addMouseListeners={false}
        className={`workspace-nav${navigationOpen ? ' navigation-open' : ''}`} aria-label="Investigation navigation">
        <div className="nav-group">
          <p>Workspace</p>
          <SideNavItems>
            {destinations.map(item => <SideNavLink key={item.id} href={`#${item.id}`} renderIcon={item.icon}
              isActive={destination === item.id} onClick={event => {
                event.preventDefault();
                show(item.id);
                requestAnimationFrame(() => { document.getElementById('investigation-title')?.focus(); window.scrollTo(0, 0); });
              }}>{item.label}</SideNavLink>)}
          </SideNavItems>
        </div>
        <div className="nav-footer"><DataBase size={17} /><div>{publicDemo ? "Captured evidence" : "Local data plane"}<small>Apache Kafka · Apache Flink</small></div></div>
      </SideNav>
      <main id="main-content" tabIndex={-1}>
        <div className="page-context"><span>{publicDemo ? "Read-only demo" : "Local sandbox"}</span><ChevronRight size={14} /><span>{destinations.find(item => item.id === destination)?.label}</span></div>
        <div className="page-title-row">
          <div><h1 id="investigation-title" tabIndex={-1}>{{
            overview: 'Processing overview', pipelines: 'Pipeline explorer', investigations: 'Inventory balance discrepancy', activity: 'Capture activity',
          }[destination]}</h1></div>
          {pinned && <Tag type={pinned.status === 'verified' ? 'gray' : pinned.status === 'failed' ? 'red' : 'blue'} size="md">
            {pinned.status === 'verified' ? 'Captured run' : pinned.status === 'running' ? 'Active capture as reported' : 'Failed capture'}</Tag>}
        </div>
        <div className="capture-meta" aria-label="Capture and connection status">
          <span role="status" className={`connection ${connection}`}><span />{publicDemo && connection === "connected" ? "Archived evidence loaded" : connectionLabels[connection]}</span>
          {pinned && <><span className="capture-divider" /><span>Revision {pinned.revision} pinned</span>
            <span className="capture-divider" /><time dateTime={pinned.provenance.captured_at}>{utc(pinned.provenance.captured_at)}</time></>}
        </div>
        {newer && <div className="update-banner" role="status"><Information size={18} />
          <span>New evidence is available at revision {newer.revision}. This investigation remains pinned.</span>
          <Button size="sm" kind="tertiary" onClick={loadLatest}>Load newer capture</Button>
        </div>}
        {issue && <div className="update-banner" role="status"><Information size={18} />
          {issue === 'missing' ? 'No streaming evidence is available.' : 'The evidence API is unavailable or returned invalid data.'}
          {pinned && ' Showing the last pinned capture.'}
        </div>}
        {!pinned && !issue && <p role="status" className="empty-block">Loading investigation evidence…</p>}
        {pinned && destination === 'overview' && <Overview snapshot={pinned}
          onInvestigate={() => navigate({ section: 'evidence', anchor: 'investigation-title' })} onPipelines={() => show('pipelines')} />}
        {pinned && destination === 'pipelines' && <div className="detail-stack">
          <Topology snapshot={pinned} resource={resource} onSelect={selectResource} />
          <Button kind="tertiary" size="sm" onClick={() => navigate({ section: 'resolution', anchor: 'sql-comparison' })}>Inspect captured SQL</Button>
        </div>}
        {pinned && destination === 'activity' && <CaptureActivity snapshot={pinned} replay={replay}
          onInvestigate={() => navigate({ section: 'evidence', anchor: 'investigation-title' })}
          onReplay={() => navigate({ section: 'resolution', anchor: 'historical-replay' })} />}
        {pinned && destination === 'investigations' && <>
          <Layer as="section" className="surface summary" aria-labelledby="summary-heading">
            <div className="section-heading">
              <div className="icon-heading"><Activity size={19} /><div><h2 id="summary-heading">Continuous processing</h2>
                <p>Inventory updates from the selected Kafka and Flink capture</p></div></div>
              <Tag type={latestStep?.faulty_gap_units ? 'red' : 'gray'} size="sm">{latestStep?.faulty_gap_units ? 'Mismatch detected' : 'No mismatch captured'}</Tag>
            </div>
            {latestStep ? <Comparison entry={latestStep} snapshot={pinned} /> : <p className="empty-block">Waiting for captured output records.</p>}
            <div className="job-meta">Job state at capture <strong>{pinned.pipelines.faulty.flink_state}</strong><span>·</span>
              <code>{pinned.run_id}</code></div>
          </Layer>
          <section id="investigation-finding" tabIndex={-1} className="finding" aria-label="Investigation finding">
            {repeated ? <><WarningAltFilled size={21} /><div><h2>Duplicate order affected the balance</h2>
              <p>{repeated.source.value.event_id} was counted twice in the faulty branch. At offset {repeated.source.offset}, the balance fell to {repeated.faulty_output.value.available_units} against {repeated.expected_units} expected.</p>
              <button className="text-action" type="button" onClick={() => navigate({ section: 'evidence', record: recordKey(pinned, repeated), anchor: 'record-inspector' })}>
                Inspect duplicate evidence <ArrowRight size={16} /></button></div></> :
              <><Information size={20} /><p>No duplicate evidence is available in this revision.</p></>}
          </section>
          <Tabs selectedIndex={sections.indexOf(section)} onChange={({ selectedIndex }) => { demoEvent('workbench_section_open', { section: sections[selectedIndex] }); setSection(sections[selectedIndex]); }}>
            <TabList aria-label="Investigation details"><Tab>Evidence</Tab><Tab>Impact</Tab><Tab>Resolution</Tab></TabList>
            <TabPanels>
              <TabPanel><InventoryChart snapshot={pinned} selected={selected} onSelect={select} /><EventTimeline snapshot={pinned} selected={selected} onSelect={select} />
                <RecordInspector snapshot={pinned} entry={selected} onSelect={select} /></TabPanel>
              <TabPanel><div className="detail-stack"><Topology snapshot={pinned} resource={resource} onSelect={selectResource} /><Impact snapshot={pinned} /></div></TabPanel>
              <TabPanel><div className="detail-stack">{publicDemo ? <p role="note">Read-only demo: historical sandbox evidence; new executions are disabled.</p> : <SandboxReplay snapshot={pinned} />}<Resolution snapshot={pinned} replay={replay} replayError={replayError} pipeline={pipeline} onPipeline={selectResource} /></div></TabPanel>
            </TabPanels>
          </Tabs>
        </>}
      </main>
      {assistantOpen && <AssistantPanel context={pinned ? { snapshot: pinned, pipeline, selected, section, resource: destination === 'pipelines' || (destination === 'investigations' && section === 'impact') ? resource : undefined, replay } : undefined}
        provider={deterministicProvider} onNavigate={navigate} onClose={closeAssistant} focusOnOpen={focusAssistant} width={assistantWidth} onResize={setAssistantWidth} discoverModel={!publicDemo} />}
    </div>
  </Theme>;
}

createRoot(document.getElementById('root')!).render(<App />);

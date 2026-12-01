import { useCallback, useEffect, useRef, useState } from 'react';
import { ChatCustomElement, CarbonTheme, MessageResponseTypes, type ChatInstance, type PublicConfigMessaging, type RenderUserDefinedResponse } from '@carbon/ai-chat';
import { Button, IconButton, Tag } from '@carbon/react';
import { Close, ChatBot, ArrowRight } from '@carbon/react/icons';
import { askModel, capabilities, type ModelAnswer, type ModelPhase } from './aiClient';
import { get } from './api';
import { resourceNames } from './CaptureViews';
import type { Answer, InvestigationContext, InvestigationProvider, Target } from './assistant';

export function AssistantPanel({ context, provider, onNavigate, onClose, focusOnOpen, width, onResize, discoverModel = false }: {
  context?: InvestigationContext; provider: InvestigationProvider;
  onNavigate: (target: Target) => void; onClose: () => void; focusOnOpen: boolean; width?: number; onResize?: (width: number) => void; discoverModel?: boolean;
}) {
  const current = useRef(context);
  const chat = useRef<ChatInstance>(undefined);
  const [ready, setReady] = useState(false);
  const prior = useRef<Answer>(undefined);
  const turns = useRef<{ key: string; history: string[] }>({ key: '', history: [] });
  const abort = useRef<AbortController>(undefined);
  const [model, setModel] = useState<string>();
  const [mode, setMode] = useState<'model' | 'deterministic'>('deterministic');
  const [phase, setPhase] = useState<ModelPhase>();
  const [failure, setFailure] = useState<string>();
  useEffect(() => {
    if (!discoverModel) return;
    const controller = new AbortController();
    void get('/api/investigation/provider', capabilities, controller.signal).then(result => {
      if (!controller.signal.aborted && result.mode === 'model' && result.model) {
        setModel(result.model);
        setMode('model');
      }
    }).catch(() => {});
    return () => { controller.abort(); abort.current?.abort(); };
  }, [discoverModel]);
  const title = useRef<HTMLHeadingElement>(null);
  useEffect(() => { current.current = context; }, [context]);
  useEffect(() => { if (focusOnOpen) title.current?.focus(); }, [focusOnOpen]);
  const send = useCallback<NonNullable<PublicConfigMessaging['customSendMessage']>>(async (request, options, instance) => {
    const active = current.current;
    const question = request.input?.text?.trim();
    if (!question || options.signal?.aborted) return;
    if (!active) return instance.messaging.addMessage({ request_id: request.id, output: { generic: [
      { response_type: MessageResponseTypes.TEXT, text: 'Investigation evidence is unavailable. Load a capture to ask questions.' },
    ] } });
    if (mode === 'model') {
      const controller = new AbortController();
      abort.current = controller;
      const signal = options.signal ? AbortSignal.any([options.signal, controller.signal]) : controller.signal;
      const key = `${active.snapshot.run_id}:${active.snapshot.revision}`;
      if (turns.current.key !== key) turns.current = { key, history: [] };
      setFailure(undefined);
      setPhase('retrieving');
      try {
        const modelAnswer = await askModel(question, active, turns.current.history, signal, setPhase);
        if (signal.aborted) return;
        turns.current.history = [...turns.current.history, `Question: ${question}\nPrior interpretation: ${modelAnswer.finding}`.slice(0, 1200)].slice(-3);
        await instance.messaging.addMessage({ request_id: request.id, output: { generic: [
          { response_type: MessageResponseTypes.USER_DEFINED, user_defined: { modelAnswer } },
        ] } });
      } catch (error) {
        if (options.signal?.aborted) return;
        const code = error instanceof Error ? error.message : '';
        const text = controller.signal.aborted ? 'Investigation canceled in this view.' : code === 'stale_revision'
          ? 'This capture revision is stale. Load the newer capture before asking again.'
          : 'The model could not return a validated answer. Retry or switch to deterministic development mode.';
        setFailure(text);
        await instance.messaging.addMessage({ request_id: request.id, output: { generic: [
          { response_type: MessageResponseTypes.TEXT, text },
        ] } });
      } finally {
        abort.current = undefined;
        setPhase(undefined);
      }
      return;
    }
    const response = await provider.answer(question, active, prior.current, options.signal);
    if (options.signal?.aborted) return;
    prior.current = response;
    await instance.messaging.addMessage({ request_id: request.id, output: { generic: [
      { response_type: MessageResponseTypes.USER_DEFINED, user_defined: { answer: response } },
    ] } });
  }, [mode, provider]);
  const render = useCallback<RenderUserDefinedResponse>(({ messageItem }) => {
    const modelAnswer = messageItem?.user_defined?.modelAnswer as ModelAnswer | undefined;
    if (modelAnswer) {
      const stale = modelAnswer.run_id !== context?.snapshot.run_id || modelAnswer.revision !== context?.snapshot.revision;
      return <ModelMessage answer={modelAnswer} stale={stale} onNavigate={onNavigate} />;
    }
    const response = messageItem?.user_defined?.answer as Answer | undefined;
    if (!response) return null;
    const stale = response.runId !== context?.snapshot.run_id || response.revision !== context?.snapshot.revision;
    return <div className="assistant-answer">
      <strong>{response.topic === 'unavailable' ? 'Evidence limitation' : 'Finding from captured evidence'}</strong>
      <p>{response.text}</p>
      {response.topic === 'duplicate' && <div><strong>Remediation to compare</strong><p>Keep the first event per SKU and event ID. Review the captured SQL and bounded validation before evaluating a future change.</p></div>}
      {response.topic === 'duplicate' && !stale && <button type="button" className="text-action" onClick={() => onNavigate({ section: 'resolution', anchor: 'sql-comparison' })}>Compare remediation<ArrowRight size={16} /></button>}
      <small>{response.runId} · r{response.revision}</small>
      {stale && <p>This answer belongs to an earlier capture. Reassess to see current evidence.</p>}
      {!stale && response.links.map(({ label, target }) =>
        <button type="button" className="text-action" key={label} onClick={() => onNavigate(target)}>{label}<ArrowRight size={16} /></button>)}
    </div>;
  }, [context?.snapshot.run_id, context?.snapshot.revision, onNavigate]);

  const resizeStart = useRef<{ x: number; width: number }>(undefined);
  const resize = (value: number) => onResize?.(Math.min(440, Math.max(300, value)));
  return <aside className="assistant" id="assistant-panel" aria-labelledby="assistant-title">
    {width && onResize && <div role="separator" tabIndex={0} className="assistant-resize" aria-label="Resize assistant"
      aria-orientation="vertical" aria-valuemin={300} aria-valuemax={440} aria-valuenow={width}
      onKeyDown={event => {
        if (event.key !== 'ArrowLeft' && event.key !== 'ArrowRight') return;
        event.preventDefault(); resize(width + (event.key === 'ArrowLeft' ? 16 : -16));
      }}
      onPointerDown={event => {
        resizeStart.current = { x: event.clientX, width };
        event.currentTarget.setPointerCapture(event.pointerId);
      }}
      onPointerMove={event => {
        if (resizeStart.current) resize(resizeStart.current.width + resizeStart.current.x - event.clientX);
      }}
      onLostPointerCapture={() => { resizeStart.current = undefined; }} />}
    <div className="assistant-heading">
      <span className="assistant-symbol"><ChatBot size={20} aria-hidden /></span>
      <h2 id="assistant-title" ref={title} tabIndex={-1}>Investigation assistant</h2>
      <IconButton label="Close assistant" kind="ghost" size="sm" onClick={onClose}><Close /></IconButton>
    </div>
    <div className="assistant-context">
      <Tag type="blue" size="sm">{mode === 'model' ? `Local model · ${model}` : provider.label}</Tag>
      {model && <label className="assistant-mode">Investigation mode
        <select value={mode} disabled={!!phase} onChange={event => {
          setMode(event.currentTarget.value === 'model' ? 'model' : 'deterministic');
          setFailure(undefined);
        }}>
          <option value="model">Local model</option><option value="deterministic">Deterministic development</option>
        </select>
      </label>}
      <dl><dt>Context</dt><dd>{context ? `Inventory discrepancy · r${context.snapshot.revision}` : 'Capture unavailable'}</dd>
        <dt>Pipeline</dt><dd>{context?.pipeline === 'deduplicated' ? 'Corrected' : 'Faulty baseline'}</dd>
        <dt>Selected</dt><dd>{context?.resource ? resourceNames[context.resource] : context?.selected ? `${context.selected.source.value.event_id} · offset ${context.selected.source.offset}` : 'No record selected'}</dd>
      </dl>
    </div>
    <div className="prompt-choices" aria-label="Suggested prompts">
      {(context?.resource ? [
        'Explain the selected resource', context.resource === 'downstream' ? 'What downstream impact was measured?' : 'Explain the captured SQL',
      ] : ['Why did the balance diverge?', 'Explain the selected record', 'Compare the bounded replay']).map(prompt =>
        <button className="prompt-choice" key={prompt} type="button" disabled={!ready} onClick={() => {
          void chat.current?.send({ input: { text: prompt, display_content: {
            type: 'doc', content: [{ type: 'paragraph', content: [{ type: 'text', text: prompt }] }],
          } } });
        }}>{prompt}</button>)}
    </div>
    {phase && <div className="assistant-progress" role="status"><span>{phase === 'retrieving' ? 'Selecting read-only evidence tools…' : 'Reviewing retrieved evidence…'}</span>
      <Button kind="ghost" size="sm" onClick={() => abort.current?.abort()}>Cancel</Button></div>}
    {failure && <p className="assistant-progress" role="status">{failure}</p>}
    <div className="chat-frame">
      <ChatCustomElement className="embedded-chat" openChatByDefault shouldTakeFocusIfOpensAutomatically={false} disableCustomElementMobileEnhancements
        assistantName="Evidence adapter" aiEnabled={false} hideAvatar injectCarbonTheme={CarbonTheme.WHITE} launcher={{ isOn: false }} header={{ isOn: false, showAiLabel: false }} layout={{ showFrame: false }}
        messaging={{ skipWelcome: true, messageTimeoutSecs: 210, customSendMessage: send }}
        onAfterRender={instance => { chat.current = instance; setReady(true); }}
        renderUserDefinedResponse={render}
      />
    </div>
  </aside>;
}

function ModelMessage({ answer, stale, onNavigate }: { answer: ModelAnswer; stale: boolean; onNavigate: (target: Target) => void }) {
  const evidence = (heading: string, references: ModelAnswer['supporting']) => references.length > 0 &&
    <section><strong>{heading}</strong><ul className="model-evidence">{references.map(ref =>
      <li key={ref.id}><p>{ref.fact}</p>{!stale && <button type="button" className="text-action"
        onClick={() => onNavigate(ref.target)}>{ref.label}<ArrowRight size={16} /></button>}</li>)}</ul></section>;
  return <div className="assistant-answer">
    <strong>Model-assisted interpretation</strong>
    <p>{answer.finding}</p>
    <small>{answer.model} · {answer.run_id} · r{answer.revision}</small>
    <p>{stale ? 'This answer belongs to an earlier capture. Reassess to see current evidence.'
      : answer.status === 'supported' ? 'Cited evidence available' : answer.status === 'outside_scope' ? 'Outside read-only scope' : 'Insufficient evidence'}</p>
    {evidence('Supporting evidence', answer.supporting)}
    {evidence('Conflicting evidence', answer.conflicting)}
    {(answer.hypotheses.length > 0 || answer.remediation || answer.impact || answer.risks.length > 0 || answer.next_actions.length > 0) &&
      <details><summary>Hypotheses, impact and next steps</summary>
        {answer.hypotheses.length > 0 && <p><strong>Unverified alternatives.</strong> {answer.hypotheses.join(' ')}</p>}
        {answer.impact && <p><strong>Potential impact.</strong> {answer.impact}</p>}
        {answer.remediation && <p><strong>Remediation to evaluate.</strong> {answer.remediation}</p>}
        {answer.risks.length > 0 && <p><strong>Risks and limitations.</strong> {answer.risks.join(' ')}</p>}
        {answer.next_actions.length > 0 && <p><strong>Suggested next actions.</strong> {answer.next_actions.join(' ')}</p>}
      </details>}
  </div>;
}

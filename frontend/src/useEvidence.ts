import { publicDemo } from './publicDemo';
import { useEffect, useState } from 'react';
import { ApiError, get, replaySchema, snapshotSchema, type Replay, type Snapshot } from './api';

export function useEvidence() {
  const [latest, setLatest] = useState<Snapshot>();
  const [pinned, setPinned] = useState<Snapshot>();
  const [replays, setReplays] = useState<Replay[]>([]);
  const [connection, setConnection] = useState<'connecting' | 'connected' | 'reconnecting' | 'disconnected'>('connecting');
  const [issue, setIssue] = useState<'missing' | 'error'>();
  const [replayError, setReplayError] = useState(false);

  useEffect(() => {
    const controller = new AbortController();
    let incoming = 0;
    let opened = false;
    const accept = (snapshot: Snapshot) => {
      setIssue(undefined);
      setLatest(current => current?.run_id === snapshot.run_id && current.revision >= snapshot.revision ? current : snapshot);
      setPinned(current => current ?? snapshot);
    };
    const refresh = async () => {
      const sequence = incoming;
      try {
        const snapshot = await get('/api/snapshot', snapshotSchema, controller.signal);
        if (!controller.signal.aborted && sequence === incoming) accept(snapshot);
      } catch (error) {
        if (!controller.signal.aborted && sequence === incoming)
          setIssue(error instanceof ApiError && error.status === 404 ? 'missing' : 'error');
      }
    };
    const refreshReplay = () => void get('/api/replays', replaySchema, controller.signal)
      .then(result => { setReplays(result.replays); setReplayError(false); })
      .catch(() => { if (!controller.signal.aborted) setReplayError(true); });
    if (publicDemo) {
      void Promise.all([
        get('/demo/snapshot.json', snapshotSchema, controller.signal),
        get('/demo/replays.json', replaySchema, controller.signal),
      ]).then(([snapshot, result]) => {
        if (controller.signal.aborted) return;
        accept(snapshot); setReplays(result.replays); setConnection('connected');
      }).catch(() => { if (!controller.signal.aborted) { setIssue('error'); setConnection('disconnected'); } });
      return () => controller.abort();
    }
    void refresh();
    refreshReplay();
    let events: EventSource | undefined;
    const connect = () => {
      events?.close();
      const stream = new EventSource('/api/events');
      events = stream;
      stream.onopen = () => {
        if (events !== stream) return;
        setConnection('connected');
        if (opened) { void refresh(); refreshReplay(); }
        opened = true;
      };
      stream.onerror = () => {
        if (events === stream) setConnection(navigator.onLine && stream.readyState !== EventSource.CLOSED ? 'reconnecting' : 'disconnected');
      };
      stream.addEventListener('snapshot', event => {
        if (events !== stream) return;
        try {
          const snapshot = snapshotSchema.parse(JSON.parse(event.data));
          incoming++;
          setConnection('connected');
          accept(snapshot);
        } catch { setIssue('error'); }
      });
    };
    const offline = () => { events?.close(); events = undefined; setConnection('disconnected'); };
    const online = () => { setConnection('reconnecting'); connect(); void refresh(); refreshReplay(); };
    connect();
    window.addEventListener('offline', offline);
    window.addEventListener('online', online);
    return () => {
      controller.abort();
      events?.close();
      window.removeEventListener('offline', offline);
      window.removeEventListener('online', online);
    };
  }, []);
  return {
    pinned, connection, issue, replayError,
    replay: replays.find(item => item.run_id === pinned?.bounded_replay.run_id),
    newer: latest && pinned && (latest.run_id !== pinned.run_id || latest.revision > pinned.revision) ? latest : undefined,
    loadLatest: () => { if (latest) setPinned(latest); },
  };
}

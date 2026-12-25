import {
  AgenticStream,
  executeResume,
  appendFinalTextDelta,
  appendTextDelta,
  type ResumeHandler,
  type StreamErrorDetail,
  type StreamEvent,
  type StreamInterrupt,
  type StreamStatus,
  type StreamTransport,
} from '@agenticgraph/stream-client';
import { useCallback, useEffect, useRef, useState } from 'react';

export interface UseAgenticStreamOptions {
  transport: StreamTransport;
  onResume?: ResumeHandler;
}

export interface UseAgenticStreamReturn {
  /** Every text_delta of the run, every step (the narration). */
  text: string;
  /** Text of the current or last step; after a tool run, the final answer (LlmResponse::text on the server). */
  finalText: string;
  status: StreamStatus;
  error: StreamErrorDetail | null;
  interrupt: StreamInterrupt | null;
  resume: (decision: unknown) => Promise<void>;
  /** Resume from the last event after a lost connection (`error.canReconnect` is true). No-op when connected. */
  reconnect: () => Promise<void>;
  lastEvent: StreamEvent | null;
  client: AgenticStream | null;
}

/**
 * React hook bridging {@link AgenticStream} into reactive state.
 *
 * Text accumulation uses functional `setText` updates (one state slot, O(1) per delta).
 * Status/error/interrupt sync from the core via `onStatusChange` - not reimplemented here.
 * `lastEvent` updates on every event (intentional; use selectors for derived state).
 */
export function useAgenticStream(options: UseAgenticStreamOptions): UseAgenticStreamReturn {
  const { transport, onResume } = options;

  const [text, setText] = useState('');
  const [finalText, setFinalText] = useState('');
  const [status, setStatus] = useState<StreamStatus>('idle');
  const [error, setError] = useState<StreamErrorDetail | null>(null);
  const [interrupt, setInterrupt] = useState<StreamInterrupt | null>(null);
  const [lastEvent, setLastEvent] = useState<StreamEvent | null>(null);
  const [client, setClient] = useState<AgenticStream | null>(null);

  const onResumeRef = useRef(onResume);
  onResumeRef.current = onResume;

  useEffect(() => {
    let stream: AgenticStream | null = null;
    let cancelled = false;

    setText('');
    setFinalText('');
    setStatus('idle');
    setError(null);
    setInterrupt(null);
    setLastEvent(null);
    setClient(null);

    void (async () => {
      try {
        stream = await AgenticStream.connect({ transport });
      } catch (failure) {
        if (!cancelled) {
          setStatus('error');
          setError({ kind: 'connection', message: failure instanceof Error ? failure.message : String(failure), canReconnect: false });
        }

        return;
      }

      if (cancelled) {
        await stream.disconnect();

        return;
      }

      setClient(stream);
    })();

    return () => {
      cancelled = true;
      // Still connecting: stop the transport by hand, so it does not go on trying. connect() then resolves.
      void (stream ? stream.disconnect() : transport.disconnect());
    };
  }, [transport]);

  // In an effect, as useStreamSelector: all listeners of this commit are added in one tick and get the early events.
  useEffect(() => {
    if (client === null) {
      return;
    }

    let active = true;
    const syncStatus = () => {
      if (active) {
        setStatus(client.status);
        setError(client.error);
        setInterrupt(client.interrupt);
      }
    };
    const unsubEvents = client.on((event) => {
      setLastEvent(event);
      setText((current) => appendTextDelta(current, event));
      setFinalText((current) => appendFinalTextDelta(current, event));
    });
    const unsubStatus = client.onStatusChange(syncStatus);
    // After on(), so after the early events: `text` and `lastEvent` are there when `status` is `complete`.
    queueMicrotask(syncStatus);

    return () => {
      active = false;
      unsubEvents();
      unsubStatus();
    };
  }, [client]);

  const resume = useCallback(
    async (decision: unknown) => {
      if (client === null) {
        throw new Error('useAgenticStream: stream not connected');
      }

      await executeResume(client, decision, onResumeRef.current);
    },
    [client],
  );

  const reconnect = useCallback(async () => {
    await client?.reconnect();
  }, [client]);

  return {
    text,
    finalText,
    status,
    error,
    interrupt,
    resume,
    reconnect,
    lastEvent,
    client,
  };
}

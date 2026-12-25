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
import { onUnmounted, shallowRef, ref, watch, type Ref, type ShallowRef } from 'vue';

export interface UseAgenticStreamOptions {
  transport: StreamTransport;
  onResume?: ResumeHandler;
}

/**
 * Vue composable - mirror of the React hook (same fields, same semantics, Vue refs).
 */
export function useAgenticStream(options: UseAgenticStreamOptions): {
  /** Every text_delta of the run, every step (the narration). */
  text: Ref<string>;
  /** Text of the current or last step; after a tool run, the final answer (LlmResponse::text on the server). */
  finalText: Ref<string>;
  status: Ref<StreamStatus>;
  error: Ref<StreamErrorDetail | null>;
  interrupt: Ref<StreamInterrupt | null>;
  resume: (decision: unknown) => Promise<void>;
  /** Resume from the last event after a lost connection (`error.canReconnect` is true). No-op when connected. */
  reconnect: () => Promise<void>;
  lastEvent: ShallowRef<StreamEvent | null>;
  client: ShallowRef<AgenticStream | null>;
} {
  const text = ref('');
  const finalText = ref('');
  const status = ref<StreamStatus>('idle');
  const error = ref<StreamErrorDetail | null>(null);
  const interrupt = ref<StreamInterrupt | null>(null);
  const lastEvent = shallowRef<StreamEvent | null>(null);
  const client = shallowRef<AgenticStream | null>(null);

  let stream: AgenticStream | null = null;
  let connecting: StreamTransport | null = null;
  /** Bumped by every cleanup: a connect() that started before it is stale. */
  let generation = 0;

  async function connect(transport: StreamTransport): Promise<void> {
    const mine = generation;
    connecting = transport;
    let connected: AgenticStream;

    try {
      connected = await AgenticStream.connect({ transport });
    } catch (failure) {
      if (mine === generation) {
        status.value = 'error';
        error.value = { kind: 'connection', message: failure instanceof Error ? failure.message : String(failure), canReconnect: false };
      }

      return;
    }

    if (mine !== generation) {
      await connected.disconnect();

      return;
    }

    connecting = null;
    stream = connected;
    client.value = stream;
  }

  // In a watcher, as useStreamSelector: all listeners of this flush are added in one tick and get the early events.
  watch(client, (connected, _previous, onCleanup) => {
    if (connected === null) {
      return;
    }

    const syncStatus = () => {
      if (client.value === connected) {
        status.value = connected.status;
        error.value = connected.error;
        interrupt.value = connected.interrupt;
      }
    };
    const unsubEvents = connected.on((event) => {
      lastEvent.value = event;
      text.value = appendTextDelta(text.value, event);
      finalText.value = appendFinalTextDelta(finalText.value, event);
    });
    const unsubStatus = connected.onStatusChange(syncStatus);
    // After on(), so after the early events: `text` and `lastEvent` are there when `status` is `complete`.
    queueMicrotask(syncStatus);

    onCleanup(() => {
      unsubEvents();
      unsubStatus();
    });
  });

  function cleanup(): void {
    generation += 1;
    // Still connecting: stop the transport by hand, so it does not go on trying. connect() then resolves.
    void (stream ? stream.disconnect() : connecting?.disconnect());
    stream = null;
    connecting = null;
    client.value = null;
    text.value = '';
    finalText.value = '';
    status.value = 'idle';
    error.value = null;
    interrupt.value = null;
    lastEvent.value = null;
  }

  watch(
    () => options.transport,
    (transport) => {
      cleanup();
      void connect(transport);
    },
    { immediate: true },
  );

  onUnmounted(cleanup);

  async function resume(decision: unknown): Promise<void> {
    if (client.value === null) {
      throw new Error('useAgenticStream: stream not connected');
    }

    await executeResume(client.value, decision, options.onResume);
  }

  async function reconnect(): Promise<void> {
    await client.value?.reconnect();
  }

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

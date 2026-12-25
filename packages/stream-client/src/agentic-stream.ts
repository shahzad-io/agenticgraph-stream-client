import { AsyncEventStream } from './stream/async-event-stream.js';
import type { KnownEventHandler, StreamEventHandler } from './stream/async-event-stream.js';
import {
  applyConnectionDrop,
  applyEventToStreamState,
  createInitialStreamState,
  type StreamStateSnapshot,
} from './stream/stream-state.js';
import type { StreamErrorDetail } from './stream/stream-error.js';
import { parseReplayCursor } from './stream/stream-error.js';
import type { KnownStreamEvent } from './types/events.js';
import type { StreamEvent } from './types/events.js';
import type { StreamInterrupt } from './types/interrupt.js';
import type { StreamStatus } from './types/status.js';
import type {
  StreamTransport,
  StreamTransportConnectionState,
  StreamTransportStopReason,
} from './transport.js';

export interface AgenticStreamConnectOptions {
  transport: StreamTransport;
}

/** The stream that connected last on each transport. Only that stream's disconnect() stops the transport. */
const owners = new WeakMap<StreamTransport, AgenticStream>();

export type StatusChangeHandler = (status: StreamStatus, snapshot: StreamStateSnapshot) => void;

/**
 * Framework-agnostic streaming client. One internal {@link AsyncEventStream} feeds all APIs.
 */
export class AgenticStream {
  private readonly transport: StreamTransport;

  private readonly eventStream = new AsyncEventStream();

  private state: StreamStateSnapshot = createInitialStreamState();

  private statusListeners = new Map<symbol, StatusChangeHandler>();

  private transportEventHandler: ((event: StreamEvent) => void) | null = null;

  private connectionStateUnsubscribe: (() => void) | null = null;

  private connected = false;

  private reconnecting = false;

  private constructor(transport: StreamTransport) {
    this.transport = transport;
  }

  /**
   * Connect a transport and return the stream.
   *
   * Resolves once the transport reports `connected`, or when it is stopped by hand
   * (`transport.disconnect()`, stop reason `manual`) first: then the stream is already stopped.
   * Rejects when the transport reports `failed`, or stops for any other reason (for example
   * `unauthorized`), first.
   */
  static async connect(options: AgenticStreamConnectOptions): Promise<AgenticStream> {
    const stream = new AgenticStream(options.transport);
    await stream.initialize();

    return stream;
  }

  get status(): StreamStatus {
    return this.state.status;
  }

  get interrupt(): StreamInterrupt | null {
    return this.state.interrupt;
  }

  get error(): StreamErrorDetail | null {
    return this.state.error;
  }

  /**
   * Observe status transitions (for framework adapters). Returns unsubscribe.
   */
  onStatusChange(handler: StatusChangeHandler): () => void {
    const id = Symbol('status');
    this.statusListeners.set(id, handler);

    return () => {
      this.statusListeners.delete(id);
    };
  }

  /**
   * Fresh async iterable over the internal event stream (no replay).
   * Multiple concurrent iterators each receive events from creation forward. Events that arrived before
   * the first `on()`, `subscribe()` or `events()` are saved and go to it; a later listener does not get them.
   */
  events(): AsyncIterable<StreamEvent> {
    return this.eventStream.createIterable();
  }

  on(handler: StreamEventHandler): () => void;

  on<T extends KnownStreamEvent['eventType']>(
    eventType: T,
    handler: KnownEventHandler<T>,
  ): () => void;

  on(
    eventTypeOrHandler: unknown,
    maybeHandler?: unknown,
  ): () => void {
    if (typeof eventTypeOrHandler === 'function') {
      return this.eventStream.addListener(undefined, eventTypeOrHandler as StreamEventHandler);
    }

    return this.eventStream.addListener(
      eventTypeOrHandler as KnownStreamEvent['eventType'],
      maybeHandler as StreamEventHandler,
    );
  }

  off(eventType: string | undefined, handler: StreamEventHandler): void {
    this.eventStream.removeListener(eventType, handler);
  }

  subscribe(handler: StreamEventHandler): () => void;

  subscribe<T extends KnownStreamEvent['eventType']>(
    eventType: T,
    handler: KnownEventHandler<T>,
  ): () => void;

  subscribe(
    eventTypeOrHandler: unknown,
    maybeHandler?: unknown,
  ): () => void {
    if (typeof eventTypeOrHandler === 'function') {
      return this.on(eventTypeOrHandler as StreamEventHandler);
    }

    return this.on(
      eventTypeOrHandler as KnownStreamEvent['eventType'],
      maybeHandler as StreamEventHandler,
    );
  }

  async disconnect(): Promise<void> {
    this.connectionStateUnsubscribe?.();
    this.connectionStateUnsubscribe = null;
    this.transportEventHandler = null;
    this.eventStream.close();
    this.connected = false;

    // A newer stream (React StrictMode remount, a remount during connect) took the transport: leave it running.
    if (owners.get(this.transport) === this) {
      owners.delete(this.transport);
      await this.transport.disconnect();
    }
  }

  /**
   * Manual reconnect. No-op when already connected. SSETransport reconnects by itself;
   * use this after it reports `failed` (`error.canReconnect` is true). It resumes from the last
   * event, so nothing is missed or shown twice. BroadcastTransport replays from its cursor too.
   */
  async reconnect(): Promise<void> {
    if (this.reconnecting) {
      return;
    }

    if (this.transport.getConnectionState() === 'connected') {
      return;
    }

    this.reconnecting = true;

    try {
      await this.transport.reconnect();
    } finally {
      this.reconnecting = false;
    }
  }

  private async initialize(): Promise<void> {
    this.bindTransport();
    await this.transport.connect();
    await this.waitForConnectionState('connected');
    this.connected = this.transport.getConnectionState() === 'connected';
  }

  private waitForConnectionState(target: StreamTransportConnectionState): Promise<void> {
    if (this.transport.getConnectionState() === target) {
      return Promise.resolve();
    }

    const onStateChange = this.transport.onConnectionStateChange?.bind(this.transport);

    if (onStateChange === undefined) {
      return Promise.resolve();
    }

    return new Promise((resolve, reject) => {
      const settle = (state: StreamTransportConnectionState): boolean => {
        if (state === target) {
          resolve();

          return true;
        }

        if (state === 'failed') {
          reject(new Error('Stream transport failed to connect'));

          return true;
        }

        const stopReason = this.transport.getStopReason?.() ?? null;

        if (state === 'disconnected' && stopReason === 'manual') {
          resolve();

          return true;
        }

        if (state === 'disconnected' && stopReason !== null) {
          reject(new Error(`Stream transport stopped before it connected: ${stopReason}`));

          return true;
        }

        return false;
      };

      const unsubscribe = onStateChange((state) => {
        if (settle(state)) {
          unsubscribe();
        }
      });

      if (settle(this.transport.getConnectionState())) {
        unsubscribe();
      }
    });
  }

  private bindTransport(): void {
    owners.set(this.transport, this);
    this.transportEventHandler = (event: StreamEvent) => {
      this.handleEvent(event);
    };

    this.transport.onEvent(this.transportEventHandler);

    if (this.transport.onConnectionStateChange) {
      this.connectionStateUnsubscribe = this.transport.onConnectionStateChange((state, stopReason) => {
        this.handleConnectionStateChange(state, stopReason ?? null);
      });
    }
  }

  private handleEvent(event: StreamEvent): void {
    if (event.eventType === 'stream_replay_unavailable') {
      if (this.state.status === 'complete') {
        return;
      }

      const payload = event.payload as { cursor?: number; final_state?: Record<string, unknown> | null };

      this.updateState({
        ...this.state,
        status: 'error',
        error: {
          kind: 'replay_unavailable',
          cursor: parseReplayCursor(payload),
          final_state: payload.final_state,
          canReconnect: false,
        },
      });

      return;
    }

    if (event.eventType === 'stream_heartbeat') {
      return;
    }

    const next = applyEventToStreamState(event, this.state);

    if (event.eventType === 'execution_terminal') {
      // Handlers run first, while status and error still hold the previous values.
      try {
        this.eventStream.dispatch(event);
      } finally {
        this.updateState(next);
      }

      return;
    }

    this.updateState(next);
    this.eventStream.dispatch(event);
  }

  private handleConnectionStateChange(
    state: StreamTransportConnectionState,
    stopReason: StreamTransportStopReason | null,
  ): void {
    if (state === 'connected' && this.state.error?.kind === 'connection') {
      // reconnect() worked: back to streaming; replayed events (or the terminal) follow.
      this.updateState({ ...this.state, status: 'streaming', error: null });
    } else if (state === 'failed') {
      this.updateState(applyConnectionDrop(this.state, 'Reconnect attempts exhausted'));
    } else if (state === 'disconnected' && this.connected && stopReason === 'unauthorized') {
      const next = applyConnectionDrop(this.state, 'Not authorized to read the stream');
      this.updateState(next.error?.kind === 'connection' ? { ...next, error: { ...next.error, canReconnect: false } } : next);
    } else if (state === 'disconnected' && this.connected && stopReason !== 'resolver') {
      // resolveUrl returned null: the app ended the stream on purpose, not a drop.
      this.updateState(applyConnectionDrop(this.state));
    }
  }

  private updateState(next: StreamStateSnapshot): void {
    const prevStatus = this.state.status;
    this.state = next;

    if (prevStatus !== next.status) {
      for (const listener of this.statusListeners.values()) {
        listener(next.status, next);
      }
    }
  }
}

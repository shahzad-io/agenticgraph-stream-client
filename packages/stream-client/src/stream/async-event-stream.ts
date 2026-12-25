import type { KnownStreamEvent } from '../types/events.js';
import type { StreamEvent } from '../types/events.js';

export type StreamEventHandler = (event: StreamEvent) => void;

interface ListenerEntry {
  filter: string | undefined;
  handler: StreamEventHandler;
}

interface IteratorSink {
  push(event: StreamEvent): void;
  close(): void;
}

/**
 * Single internal async event stream - the source of truth for all consumption APIs.
 * Transport events enter via {@link dispatch}; `.on`, `.subscribe`, and `.events()` all read from here.
 */
export class AsyncEventStream {
  private listeners = new Map<symbol, ListenerEntry>();

  private iteratorSinks = new Set<IteratorSink>();

  private closed = false;

  /** Events that arrived before the first listener; null after they are delivered, or when there were none. */
  private early: StreamEvent[] | null = [];

  dispatch(event: StreamEvent): void {
    if (this.early !== null) {
      this.early.push(event);

      return;
    }

    this.deliver(event);
  }

  private deliver(event: StreamEvent): void {
    if (this.closed) {
      return;
    }

    for (const entry of this.listeners.values()) {
      if (entry.filter === undefined || event.eventType === entry.filter) {
        entry.handler(event);
      }
    }

    for (const sink of this.iteratorSinks) {
      sink.push(event);
    }
  }

  /** In a microtask, so every listener that is added in the same tick gets the early events. */
  private releaseEarly(): void {
    if (!this.early?.length) {
      this.early = null;

      return;
    }

    queueMicrotask(() => {
      // Every listener is gone again (an unsubscribe in the same tick): keep the events for the next one.
      if (this.early === null || (this.listeners.size === 0 && this.iteratorSinks.size === 0)) {
        return;
      }

      // Not forEach: an event that arrives during the delivery goes to the end, and is delivered here too.
      for (const event of this.early) {
        try {
          this.deliver(event);
        } catch (error) {
          queueMicrotask(() => {
            throw error;
          });
        }
      }

      this.early = null;
    });
  }

  addListener(filter: string | undefined, handler: StreamEventHandler): () => void {
    const id = Symbol('listener');
    this.listeners.set(id, { filter, handler });
    this.releaseEarly();

    return () => {
      this.listeners.delete(id);
    };
  }

  removeListener(filter: string | undefined, handler: StreamEventHandler): boolean {
    for (const [id, entry] of this.listeners) {
      if (entry.filter === filter && entry.handler === handler) {
        this.listeners.delete(id);

        return true;
      }
    }

    return false;
  }

  /**
   * Returns a fresh async iterable. Each iterator receives events from the moment it is created
   * forward (no replay). The first listener or iterator also gets the events that arrived before it. Multiple concurrent `.events()` iterators are supported - each gets
   * every event dispatched after its creation.
   */
  createIterable(): AsyncIterable<StreamEvent> {
    const stream = this;
    const queue: StreamEvent[] = [];
    let wakeup: (() => void) | null = null;
    let done = false;

    const sink: IteratorSink = {
      push(event: StreamEvent) {
        queue.push(event);
        wakeup?.();
      },
      close() {
        done = true;
        wakeup?.();
      },
    };

    this.iteratorSinks.add(sink);
    this.releaseEarly();

    return {
      [Symbol.asyncIterator]() {
        return {
          async next(): Promise<IteratorResult<StreamEvent>> {
            while (queue.length === 0 && !done) {
              await new Promise<void>((resolve) => {
                wakeup = resolve;
              });
            }

            if (queue.length > 0) {
              return { value: queue.shift()!, done: false };
            }

            return { value: undefined as unknown as StreamEvent, done: true };
          },
          async return(): Promise<IteratorResult<StreamEvent>> {
            stream.iteratorSinks.delete(sink);
            done = true;
            wakeup?.();

            return { value: undefined as unknown as StreamEvent, done: true };
          },
        };
      },
    };
  }

  close(): void {
    this.closed = true;
    this.early = null;

    for (const sink of this.iteratorSinks) {
      sink.close();
    }

    this.listeners.clear();
  }
}

export type KnownEventHandler<T extends KnownStreamEvent['eventType']> = (
  event: Extract<KnownStreamEvent, { eventType: T }>,
) => void;

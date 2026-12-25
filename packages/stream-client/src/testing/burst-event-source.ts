// A fake EventSource for a page that joins late: the server sends the stored events at once, right after the headers.
import { parseSseFrame } from '../index.js';
import type { EventSourceLike } from '../transports/sse-types.js';

export interface BurstOptions {
  /** Microtasks between `open` and the stored events. 0: at once. More: after a direct on(), before any later task. */
  microtasks?: number;
  /** The first connection sends only this many events, then stays open. Default: every event of the recorded run. */
  first?: number;
}

/** Over the recorded answer of the SSE route. It honours `?cursor=`, as the server does. */
export function burstEventSource(sse: string, options: BurstOptions = {}) {
  const frames = sse.split('\n\n').flatMap((block) => {
    const frame = parseSseFrame(block);

    return frame?.id && frame.eventType ? [{ type: frame.eventType, data: JSON.stringify(frame.data), seq: Number(frame.id) }] : [];
  });
  const urls: string[] = [];
  let current: { source: EventSourceLike; send(from: number, to: number): void } | null = null;

  const factory = (url: string): EventSourceLike => {
    const listeners = new Map<string, (event: MessageEvent) => void>();
    let closed = false;
    const source: EventSourceLike = {
      url,
      onopen: null,
      onerror: null,
      readyState: 0,
      addEventListener: (type, listener) => void listeners.set(type, listener),
      removeEventListener: (type) => void listeners.delete(type),
      close: () => {
        closed = true;
      },
    };
    const cursor = Number(new URL(url, 'http://app.test').searchParams.get('cursor') ?? 0);
    const send = (from: number, to: number): void => {
      for (const frame of frames) {
        if (!closed && frame.seq > from && frame.seq <= to) {
          listeners.get(frame.type)?.({ type: frame.type, data: frame.data } as MessageEvent);
        }
      }
    };
    const to = urls.length === 0 && options.first !== undefined ? options.first : Infinity;
    urls.push(url);
    current = { source, send };

    void (async () => {
      // The answer of a server always comes in a later task.
      await new Promise((done) => setTimeout(done, 0));
      source.onopen?.(new Event('open'));

      for (let i = 0; i < (options.microtasks ?? 0); i += 1) {
        await null;
      }

      send(cursor, to);
    })();

    return source;
  };

  return {
    factory,
    urls,
    /** Live events on the open connection: after `from`, up to `to`. */
    send: (from: number, to: number) => current?.send(from, to),
    /** The connection drops. */
    fail: () => current?.source.onerror?.(new Event('error')),
  };
}

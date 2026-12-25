// Events that arrive before the first listener (lost up to 0.2.2). Runs recorded from core 0.3.
import { createServer } from 'node:http';
import type { AddressInfo } from 'node:net';
import { EventSource } from 'eventsource';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { AgenticStream } from './agentic-stream.js';
import { fakeEcho, fakeRoutes, loadRuns, type RecordedRun } from './testing/broadcast-fakes.js';
import { burstEventSource } from './testing/burst-event-source.js';
import { makeExecutionTerminalEvent, makeTextDeltaEvent } from './testing/event-fixtures.js';
import { BroadcastTransport } from './transports/broadcast-transport.js';
import { MockTransport } from './transports/mock-transport.js';
import { SSETransport } from './transports/sse-transport.js';
import type { StreamEvent } from './types/events.js';

const run = loadRuns().streamed as RecordedRun;
const stored = run.stored.map((e) => `${e.type}:${e.body.seq}`);
const names = (events: StreamEvent[]) => events.map((e) => `${e.eventType}:${(e as { seq?: number }).seq}`);
const sleep = (ms = 20) => new Promise((done) => setTimeout(done, ms));

/** Listens, and waits until everything that is saved or on its way has arrived. */
async function collect(stream: AgenticStream): Promise<string[]> {
  const events: StreamEvent[] = [];
  stream.on((event) => {
    events.push(event);
  });
  await sleep();

  return names(events);
}

async function mock() {
  const transport = new MockTransport();
  const stream = await AgenticStream.connect({ transport });

  return { transport, stream };
}

const text = (events: StreamEvent[]) => events.map((e) => (e.payload as { delta?: string }).delta ?? e.eventType).join('');

afterEach(() => {
  vi.unstubAllGlobals();
});

describe('events before the first listener: SSE', () => {
  it.each([
    ['directly after connect()', 0],
    ['after an await', 20],
  ])('custom eventSourceFactory, on() %s', async (_name, wait) => {
    const stream = await AgenticStream.connect({
      transport: new SSETransport({ url: '/s/1', eventSourceFactory: burstEventSource(run.sse).factory }),
    });

    if (wait > 0) {
      await sleep(wait);
    }

    expect(await collect(stream)).toEqual(stored);
    expect(stream.status).toBe('complete');
  });

  it.each([
    ['directly after connect()', 0],
    ['after an await', 50],
  ])('the eventsource package on a real server, on() %s', async (_name, wait) => {
    const server = createServer((_request, response) => {
      response.writeHead(200, { 'Content-Type': 'text/event-stream' });
      response.end(run.sse);
    });
    await new Promise<void>((done) => server.listen(0, '127.0.0.1', done));

    try {
      const stream = await AgenticStream.connect({
        transport: new SSETransport({
          url: `http://127.0.0.1:${(server.address() as AddressInfo).port}/s/1`,
          eventSourceFactory: (url) => new EventSource(url),
        }),
      });

      if (wait > 0) {
        await sleep(wait);
      }

      const events: StreamEvent[] = [];
      stream.on((event) => {
        events.push(event);
      });
      await vi.waitFor(() => expect(names(events)).toEqual(stored));
      expect(stream.status).toBe('complete');
    } finally {
      server.close();
      server.closeAllConnections();
    }
  });

  it.each([
    ['before the reconnect', true],
    ['after the reconnect', false],
  ])('a reconnect with a cursor, first listener %s: each event once, in order', async (_name, before) => {
    vi.stubGlobal('fetch', async () => new Response(''));
    const source = burstEventSource(run.sse, { first: 11 });
    const stream = await AgenticStream.connect({
      transport: new SSETransport({ url: '/s/1', eventSourceFactory: source.factory, baseDelayMs: 1 }),
    });
    await sleep();
    const events: StreamEvent[] = [];
    const listen = () => stream.on((event) => void events.push(event));

    if (before) {
      listen();
    }

    source.fail();
    await vi.waitFor(() => expect(stream.status).toBe('complete'));

    if (!before) {
      listen();
    }

    await sleep();
    expect(source.urls).toEqual(['/s/1?custom_events=wrap', '/s/1?custom_events=wrap&cursor=11']);
    expect(names(events)).toEqual(stored);
  });
});

describe('events before the first listener: Broadcast', () => {
  async function broadcast(visible: number) {
    const routes = fakeRoutes(run, { visible });
    vi.stubGlobal('fetch', routes.fetch);
    const echo = fakeEcho();
    const stream = await AgenticStream.connect({
      transport: new BroadcastTransport({ echo: echo.echo, channel: 'private-agenticgraph.stream.s1', replayUrl: '/s/s1/events', token: 't1' }),
    });

    return { routes, echo, stream };
  }

  it('replay: a finished run, on() after an await', async () => {
    const { stream } = await broadcast(run.stored.length);
    await sleep();

    expect(await collect(stream)).toEqual(stored);
    expect(stream.status).toBe('complete');
  });

  it('live: frames before and after a late on()', async () => {
    const { routes, echo, stream } = await broadcast(0);
    await sleep();
    routes.visible = run.stored.length;
    run.broadcast.slice(0, 12).forEach((frame) => echo.push(frame));
    await sleep();
    const events: StreamEvent[] = [];
    stream.on((event) => {
      events.push(event);
    });
    run.broadcast.slice(12).forEach((frame) => echo.push(frame));
    await vi.waitFor(() => expect(stream.status).toBe('complete'));

    expect(names(events)).toEqual(stored);
  });

  it('replay and live: a late join, on() after an await', async () => {
    const { routes, echo, stream } = await broadcast(8);
    await sleep();
    routes.visible = run.stored.length;
    run.broadcast.forEach((frame) => echo.push(frame));
    await sleep();

    expect(await collect(stream)).toEqual(stored);
  });
});

describe('saved events: who gets them, and when', () => {
  it('every listener of the same tick gets them, a later listener gets only new events', async () => {
    const { transport, stream } = await mock();
    transport.emitSequence([makeTextDeltaEvent('a'), makeTextDeltaEvent('b')]);
    const [first, second, later]: StreamEvent[][] = [[], [], []];
    stream.on((event) => void first!.push(event));
    stream.on('text_delta', (event) => void second!.push(event));
    await sleep();
    stream.on((event) => void later!.push(event));
    transport.emit(makeTextDeltaEvent('c'));
    await sleep();

    expect([first, second, later].map((events) => text(events!))).toEqual(['abc', 'abc', 'c']);
  });

  it('events() gets them too', async () => {
    const { transport, stream } = await mock();
    transport.emitSequence([makeTextDeltaEvent('a'), makeTextDeltaEvent('b')]);
    await sleep();
    const events: StreamEvent[] = [];

    for await (const event of stream.events()) {
      events.push(event);

      if (events.length === 2) {
        break;
      }
    }

    expect(text(events)).toBe('ab');
  });

  it('a live event that arrives before or during the delivery comes after them', async () => {
    const { transport, stream } = await mock();
    transport.emitSequence([makeTextDeltaEvent('a'), makeTextDeltaEvent('b')]);
    const events: StreamEvent[] = [];
    stream.on((event) => {
      events.push(event);

      if (events.length === 1) {
        transport.emit(makeTextDeltaEvent('d'));
      }
    });
    transport.emit(makeTextDeltaEvent('c'));
    await sleep();
    transport.emit(makeTextDeltaEvent('e'));

    expect(text(events)).toBe('abcde');
  });

  it('subscribe, unsubscribe, subscribe in one tick delivers them once', async () => {
    const { transport, stream } = await mock();
    transport.emitSequence([makeTextDeltaEvent('a'), makeTextDeltaEvent('b')]);
    const events: StreamEvent[] = [];
    const handler = (event: StreamEvent) => void events.push(event);
    stream.on(handler)();
    stream.on(handler);
    await sleep();

    expect(text(events)).toBe('ab');
  });

  it('an unsubscribe before the delivery keeps them for the next listener', async () => {
    const { transport, stream } = await mock();
    transport.emit(makeTextDeltaEvent('a'));
    const gone: StreamEvent[] = [];
    stream.on((event) => void gone.push(event))();
    await sleep();
    transport.emit(makeTextDeltaEvent('b'));
    const events: StreamEvent[] = [];
    stream.on((event) => void events.push(event));
    await sleep();

    expect(gone).toEqual([]);
    expect(text(events)).toBe('ab');
  });

  it('disconnect() before the first listener drops them', async () => {
    const { transport, stream } = await mock();
    transport.emit(makeTextDeltaEvent('a'));
    await stream.disconnect();

    expect(await collect(stream)).toEqual([]);
  });

  it('disconnect() before or during the delivery stops it', async () => {
    for (const during of [false, true]) {
      const { transport, stream } = await mock();
      transport.emitSequence([makeTextDeltaEvent('a'), makeTextDeltaEvent('b')]);
      const events: StreamEvent[] = [];
      const iterated: StreamEvent[] = [];
      stream.on((event) => {
        events.push(event);
        void stream.disconnect();
      });
      const iterable = stream.events();

      if (!during) {
        await stream.disconnect();
      }

      for await (const event of iterable) {
        iterated.push(event);
      }

      expect(text(events)).toBe(during ? 'a' : '');
      expect(iterated.length).toBeLessThanOrEqual(events.length);
    }
  });

  it('a handler that throws does not stop the delivery, and the error is not hidden', async () => {
    const errors: unknown[] = [];
    vi.stubGlobal('queueMicrotask', (task: () => void) => void Promise.resolve().then(task).catch((error) => errors.push(error)));
    const { transport, stream } = await mock();
    transport.emitSequence([makeTextDeltaEvent('a'), makeTextDeltaEvent('b')]);
    const events: StreamEvent[] = [];
    stream.on((event) => {
      events.push(event);

      if (events.length === 1) {
        throw new Error('handler failed');
      }
    });
    await sleep();

    expect(text(events)).toBe('ab');
    expect(errors).toEqual([new Error('handler failed')]);
  });

  it('a run that ended before the first listener: the terminal handler runs after the status change', async () => {
    const { transport, stream } = await mock();
    transport.emitSequence([makeTextDeltaEvent('a'), makeExecutionTerminalEvent('completed')]);
    const seen: string[] = [];
    stream.on('execution_terminal', () => void seen.push(stream.status));
    await sleep();

    expect(seen).toEqual(['complete']);
  });
});

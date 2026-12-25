// Events that arrive before the effects of the commit that sets `client` (lost for useStreamSelector up to 0.2.2).
import { act, render, waitFor } from '@testing-library/react';
import { StrictMode, useEffect, useMemo } from 'react';
import { afterEach, describe, expect, it, vi } from 'vitest';
import {
  AgenticStream,
  BroadcastTransport,
  MockTransport,
  nodeTextSelector,
  SSETransport,
  type StreamEvent,
  type StreamTransport,
} from '@agenticgraph/stream-client';
import { fakeEcho, fakeRoutes, loadRuns, type RecordedRun } from '../../stream-client/src/testing/broadcast-fakes.js';
import { burstEventSource, type BurstOptions } from '../../stream-client/src/testing/burst-event-source.js';
import { makeTextDeltaEvent } from '../../stream-client/src/testing/event-fixtures.js';
import { useAgenticStream } from './useAgenticStream.js';
import { useStreamSelector } from './useStreamSelector.js';

const run = loadRuns().streamed as RecordedRun;
const stored = run.stored.map((e) => `${e.type}:${e.body.seq}`).join(' ');
const names = (events: readonly StreamEvent[]) => events.map((e) => `${e.eventType}:${(e as { seq?: number }).seq}`).join(' ');

function Selected({ client }: { client: AgenticStream | null }) {
  return <p data-testid="child">{useStreamSelector(client, names)}</p>;
}

/** As the docs show it: the selector takes `client` from useAgenticStream, in the same component. */
function Answer({ transport }: { transport: StreamTransport }) {
  const { text, status, client, lastEvent } = useAgenticStream({ transport });
  const draft = useStreamSelector(client, useMemo(() => nodeTextSelector('agent'), []));
  const events = useStreamSelector(client, names);

  // An app that saves the answer when the run is complete.
  useEffect(() => {
    if (status === 'complete') {
      completed.push([text, lastEvent?.eventType]);
    }
  }, [status]);

  return (
    <>
      <p data-testid="text">{text}</p>
      <p data-testid="status">{status}</p>
      <p data-testid="draft">{draft}</p>
      <p data-testid="events">{events}</p>
      {client && <Selected client={client} />}
    </>
  );
}

/** What the app sees when `status` becomes `complete`. */
let completed: unknown[] = [];

function sse(options?: BurstOptions) {
  const source = burstEventSource(run.sse, options);

  return { source, transport: new SSETransport({ url: '/s/1', eventSourceFactory: source.factory }) };
}

const all = { text: run.text, status: 'complete', draft: run.text, events: stored, child: stored };

async function expectAll(view: ReturnType<typeof render>) {
  const shown = () => Object.fromEntries(Object.keys(all).map((id) => [id, view.queryByTestId(id)?.textContent]));
  await waitFor(() => expect(shown().status).toBe('complete'));
  await act(() => new Promise((done) => setTimeout(done, 20)));
  expect(shown()).toEqual(all);
  expect(completed).toEqual([[run.text, 'execution_terminal']]);
}

const wrappers = [
  ['', undefined],
  [' in StrictMode', StrictMode],
] as const;

afterEach(() => {
  completed = [];
  vi.unstubAllGlobals();
});

describe.each(wrappers)('events before the first effect (React)%s', (_name, wrapper) => {
  // 20 microtasks: after a direct on(), before React runs the effects. As a browser that has the events in the first packet.
  it.each([0, 20])('a reload of a finished run: hook, selectors and child have every event (%i microtasks)', async (microtasks) => {
    await expectAll(render(<Answer transport={sse({ microtasks }).transport} />, { wrapper }));
  });

  it('a run that is still going: the stored events, then the live ones', async () => {
    const { source, transport } = sse({ first: 11, microtasks: 20 });
    const view = render(<Answer transport={transport} />, { wrapper });
    await waitFor(() => expect(view.queryByTestId('child')).not.toBeNull());
    act(() => source.send(11, Infinity));

    await expectAll(view);
  });

  it('Broadcast: a finished run comes from the replay route', async () => {
    vi.stubGlobal('fetch', fakeRoutes(run).fetch);
    const transport = new BroadcastTransport({ echo: fakeEcho().echo, channel: 'private-agenticgraph.stream.s1', replayUrl: '/s/s1/events', token: 't1' });

    await expectAll(render(<Answer transport={transport} />, { wrapper }));
  });

  it('a selector is the only listener, on a stream that the app connected itself', async () => {
    const client = await AgenticStream.connect({ transport: sse().transport });
    const view = render(<Selected client={client} />, { wrapper });

    await waitFor(() => expect(view.getByTestId('child').textContent).toBe(stored));
  });
});

it('a new transport starts with an empty text and gets its own early events (React)', async () => {
  const first = new MockTransport();
  const view = render(<Answer transport={first} />);
  await waitFor(() => expect(view.queryByTestId('child')).not.toBeNull());
  act(() => first.emit(makeTextDeltaEvent('old')));
  await waitFor(() => expect(view.getByTestId('text').textContent).toBe('old'));
  view.rerender(<Answer transport={sse({ microtasks: 20 }).transport} />);

  await expectAll(view);
});

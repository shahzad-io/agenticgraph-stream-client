// Events that arrive before useAgenticStream listens (lost with some EventSource implementations up to 0.2.2).
import { flushPromises, mount } from '@vue/test-utils';
import { defineComponent, h, toRef, watch, type PropType } from 'vue';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { BroadcastTransport, SSETransport, type AgenticStream, type StreamEvent, type StreamTransport } from '@agenticgraph/stream-client';
import { fakeEcho, fakeRoutes, loadRuns, type RecordedRun } from '../../stream-client/src/testing/broadcast-fakes.js';
import { burstEventSource } from '../../stream-client/src/testing/burst-event-source.js';
import { useAgenticStream, useStreamSelector } from './index.js';

const run = loadRuns().streamed as RecordedRun;
const stored = run.stored.map((e) => `${e.type}:${e.body.seq}`).join(' ');
const names = (events: readonly StreamEvent[]) => events.map((e) => `${e.eventType}:${(e as { seq?: number }).seq}`).join(' ');

const Selected = defineComponent({
  props: { client: { type: Object as PropType<AgenticStream>, required: true } },
  setup(props) {
    const events = useStreamSelector(toRef(props, 'client'), names);

    return () => h('p', { id: 'child' }, events.value);
  },
});

/** As the docs show it, with a child that mounts when `client` is set. */
const Answer = defineComponent({
  props: { transport: { type: Object as PropType<StreamTransport>, required: true } },
  setup(props) {
    const { text, status, client, lastEvent } = useAgenticStream({ transport: props.transport });
    const events = useStreamSelector(client, names);

    // An app that saves the answer when the run is complete.
    watch(status, (next) => {
      if (next === 'complete') {
        completed.push([text.value, lastEvent.value?.eventType]);
      }
    });

    return () => [
      h('p', { id: 'text' }, text.value),
      h('p', { id: 'status' }, status.value),
      h('p', { id: 'events' }, events.value),
      client.value && h(Selected, { client: client.value }),
    ];
  },
});

/** What the app sees when `status` becomes `complete`. */
let completed: unknown[] = [];

async function expectAll(transport: StreamTransport) {
  const view = mount(Answer, { props: { transport } });
  await vi.waitFor(() => expect(view.get('#status').text()).toBe('complete'));
  await flushPromises();

  expect(Object.fromEntries(['text', 'events', 'child'].map((id) => [id, view.get(`#${id}`).text()]))).toEqual({
    text: run.text.trim(),
    events: stored,
    child: stored,
  });
  expect(completed).toEqual([[run.text, 'execution_terminal']]);
}

afterEach(() => {
  completed = [];
  vi.unstubAllGlobals();
});

describe('events before the first listener (Vue)', () => {
  it.each([0, 1, 2, 3, 4, 5, 20])('a reload of a finished run: composable, selector and child have every event (%i microtasks)', async (microtasks) => {
    await expectAll(new SSETransport({ url: '/s/1', eventSourceFactory: burstEventSource(run.sse, { microtasks }).factory }));
  });

  it('Broadcast: a finished run comes from the replay route', async () => {
    vi.stubGlobal('fetch', fakeRoutes(run).fetch);
    await expectAll(
      new BroadcastTransport({ echo: fakeEcho().echo, channel: 'private-agenticgraph.stream.s1', replayUrl: '/s/s1/events', token: 't1' }),
    );
  });
});

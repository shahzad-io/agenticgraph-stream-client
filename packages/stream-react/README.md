# @agenticgraph/stream-react

React hooks for [AgenticGraph](https://github.com/shahzad-io/agenticgraph) streaming: `useAgenticStream` and `useStreamSelector`, on top of [@agenticgraph/stream-client](https://www.npmjs.com/package/@agenticgraph/stream-client).

**Pre-1.0:** minor versions may contain breaking changes. Read the [CHANGELOG](https://github.com/shahzad-io/agenticgraph-stream-client/blob/main/CHANGELOG.md) before you upgrade.

```bash
npm install @agenticgraph/stream-client @agenticgraph/stream-react
```

```tsx
import { SSETransport } from '@agenticgraph/stream-client';
import { useAgenticStream } from '@agenticgraph/stream-react';
import { useMemo } from 'react';

function Chat({ streamId }: { streamId: string }) {
  // Make the transport once per stream. A new transport on each render opens a new connection each time.
  const transport = useMemo(() => new SSETransport({ url: `/agentic-graph/streams/${streamId}` }), [streamId]);
  const { text, status, error } = useAgenticStream({ transport });

  return <p>{error ? `Error: ${error.kind}` : text} ({status})</p>;
}
```

`text` holds every `text_delta` of the run (every step); `finalText` the current or last step, so after a tool run the final answer.

Broadcast (core 0.3): build the transport from the descriptor with `createStreamTransport()`. The hook does not change. Echo setup with `streamChannelAuthorizer()`: the [stream-client README](https://www.npmjs.com/package/@agenticgraph/stream-client).

```tsx
import { createStreamTransport, type StreamDescriptor } from '@agenticgraph/stream-client';
import { useAgenticStream } from '@agenticgraph/stream-react';
import { useMemo } from 'react';

function Chat({ descriptor }: { descriptor: StreamDescriptor }) {
  // descriptor = $handle->stream()->toArray(); make the transport once per stream
  const transport = useMemo(() => createStreamTransport(descriptor, { echo: window.Echo }), [descriptor]);
  const { text, status } = useAgenticStream({ transport });

  return <p>{text} ({status})</p>;
}
```

Requires React 18+. Guide: [agenticgraph.dev/docs/stream-getting-started](https://agenticgraph.dev/docs/stream-getting-started); more in the [repository README](https://github.com/shahzad-io/agenticgraph-stream-client#readme).

## Compatibility

The three packages are released together:

| Package | Version | Works with |
|---|---|---|
| `agenticgraph/agenticgraph` (core) | 0.9.x | PHP 8.3+, Laravel 12.61.1+ or 13.12+, Prism 0.103 |
| `agenticgraph/vector` | 0.3.x | PHP 8.3+, Laravel 12.61.1+ or 13.12+, Prism 0.102 or 0.103, PostgreSQL with pgvector (0.8+ for iterative scan). Made for core 0.9.x, which is optional (tracing, and the time limit of retries). With core 0.8.x or older, use vector 0.2.x |
| `@agenticgraph/stream-client`, `@agenticgraph/stream-react`, `@agenticgraph/stream-vue` | 0.2.x | Core 0.3.x, 0.4.x, 0.5.x, 0.6.x, 0.7.x, 0.8.x or 0.9.x on the server (stream wire contract v1.1; `BroadcastTransport` needs core 0.3.0 or later; `SSETransport` also works with core 0.2.x; the `skipped` reason of core 0.4.0 is in the types from client 0.2.1), Node.js 18+, React 18+ or Vue 3.4+ for the adapters |

## License

MIT

`reconnect()` resumes from the last event after "Reconnect attempts exhausted" (`error.kind === 'connection'` and `error.canReconnect`). The text is kept.

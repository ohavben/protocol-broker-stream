![protocol-broker-stream](https://raw.githubusercontent.com/ohavben/protocol-broker-stream/main/assets/banner.png)

# protocol-broker-stream

Flow-controlled streaming companion for
[protocol-broker](https://www.npmjs.com/package/protocol-broker).
RPC lifecycle + event data plane + sequence barrier + credit backpressure.

- Peer-depends on `protocol-broker` (publish order: broker first).
- 33 tests. Status: 0.1.0, verified locally 2026-12-31 (33/33,
  typecheck/build clean, consumer smoke); registry smoke after publish.

## Architecture

A stream is three planes, kept separate on purpose:

```mermaid
sequenceDiagram
  participant C as Consumer (openStream)
  participant P as Producer (handleStream)
  C->>P: RPC request {streamId, input, window}
  P-->>C: event stream:chunk {seq 0..}
  C-->>P: event stream:credit {uptoSeq} (cumulative)
  P-->>C: event stream:chunk {seq ..}
  P->>C: RPC response {totalChunks}
  Note over C: complete when nextSeq == totalChunks
```

```
Lifecycle   RPC request/response ── open, totalChunks barrier, cancel
Data        stream:chunk events ── seq-numbered, reorder-buffered
Flow        stream:credit events ─ cumulative watermark uptoSeq
```

Why this shape:

- **Termination is order-independent.** `totalChunks` is a count barrier
  (like TCP FIN sequence / Kafka high-watermark): the consumer knows it
  is done when `nextSeq == totalChunks`, regardless of frame order.
- **Credits are cumulative watermarks**, not deltas: `uptoSeq` is
  idempotent under duplication and reordering. A lost credit is healed
  by the next one; a duplicated credit grants nothing twice.
- **Producer parks at the window edge.** The generator is not pulled
  beyond granted credit, so a slow consumer bounds producer memory.
- **Consumer replenishes batched** at half-window, not per chunk.

## Guarantees

- Window validated both sides, 1–256, symmetric cap (no silent clamp
  asymmetry, no NaN/Infinity bypass; producer credit watermark bounded
  by emitted + negotiated window).
- Malformed frames: unidentifiable chunk/credit frames are dropped and
  reported, never cross-kill other streams; identified malformed frames
  fail only their own stream `PROTOCOL_ERROR`.
- Beyond-grant chunk fails `STREAM_WINDOW_EXCEEDED`; reorder buffer is
  bounded by the window.
- Duplicate chunks delivered exactly once, in order.
- Duplicate producer `streamId` rejected `STREAM_EXISTS`.
- Stream IDs are secure UUIDs (`crypto.randomUUID`, `getRandomValues`
  UUIDv4 fallback; no `Math.random` fallback — `CRYPTO_UNAVAILABLE`
  if no secure source exists).
- Oversized chunk (endpoint `maxPayloadBytes`) fails its own stream
  `PAYLOAD_TOO_LARGE` instead of silently stalling credit.
- Producer generator cleanup (`iterator.return()`) runs on every exit:
  completion, error, cancellation. Pre-aborted signals never issue RPC.
- Credit emit failure retries the cumulative watermark, then fails the
  stream rather than deadlocking.

## Install

```sh
npm install protocol-broker protocol-broker-stream
```

## Quick start

```ts
import { openStream, handleStream, type StreamRpc } from "protocol-broker-stream";

type Rpc = {
  range: StreamRpc<{ count: number }>;
};

// producer side
handleStream(endpoint, "range", async function* ({ count }, ctx) {
  for (let i = 0; i < count; i++) {
    if (ctx.signal.aborted) return;
    yield i;
  }
});

// consumer side
for await (const n of openStream(client, "range", { count: 100 }, { window: 16 })) {
  console.log(n); // 0..99, in order, backpressured
}
```

## Options

| Option | Default | Meaning |
|---|---|---|
| `window` | 16 | credit window, integer 1–256 |
| `signal` | — | abort consumer + cancel producer |
| `timeoutMs` | 0 (off) | lifecycle RPC timeout |
| `drainTimeoutMs` | 5000 | wait for trailing chunks after totalChunks |
| `idleTimeoutMs` | 0 (off) | fail `STREAM_IDLE_TIMEOUT` if no chunk progress |

Timeout `0` disables, consistently. Negative/non-finite values are
rejected; large values are clamped to the timer range.

## Honest limits

- Credit bounds chunk **count**, not bytes. For a byte cap set
  `maxPayloadBytes` on the endpoint; it is enforced on inbound chunks.
- Binary chunks clone; chunk transfer lists are not wired yet.
- One chunk type per stream contract key.
- Endpoint dispose during drain does not instantly fail the consumer;
  pass `signal` or rely on drain/idle timeouts. Dispose cancels the
  lifecycle RPC; trailing-chunk waiting is bounded by `drainTimeoutMs`.
- JavaScript cannot forcibly stop uncooperative producer code whose
  `next()` never settles; producers should observe `ctx.signal`.
- `AsyncQueue` bounding is enforced externally by credit flow control,
  not internally.

## Design lineage

Credit flow control is the universal answer — TCP window, HTTP/2
WINDOW_UPDATE, Reactive Streams demand. The credit unit must match the
protected resource; here it is chunks, with bytes capped separately.
Cumulative watermarks make the control plane safe on lossy, reordering,
duplicating transports — the same transports the broker's chaos test
throws at the core.

## Comparison with other approaches

| | protocol-broker-stream | Transferable streams | RxJS / Reactive Streams | WebSocket + ad hoc chunks |
|---|---|---|---|---|
| Backpressure | cumulative credit watermark | built-in stream machinery | demand signaling | manual, usually absent |
| Termination | totalChunks count barrier | close/error signals | complete/error | convention |
| Reorder/duplicate safety | seq + barrier, idempotent | ordered pipe assumed | ordered assumed | manual |
| Cancellation | RPC cancel + ack via broker | abort signal | unsubscribe | close socket |
| Transport | any broker pipe | postMessage transfer | in-process / adapters | network only |
| Failure isolation | per-stream, malformed-frame safe | stream errors | error channel | manual |

Honest summary: transferable streams are excellent where available and
the pipe is a MessagePort. This companion exists for transports without
them, and for termination/credit semantics that survive reordering and
duplication.

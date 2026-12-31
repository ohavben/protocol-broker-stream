# Changelog

## 0.1.0 — release preparation (2026-12-29)

- Secure UUID stream IDs: `crypto.randomUUID()` with `getRandomValues()`
  UUIDv4 fallback; removed `Math.random`/Date fallback, throws
  `CRYPTO_UNAVAILABLE` with no secure source. 33 tests.
- CI: Node 20/22 matrix, build and `npm pack --dry-run` checks.
  No lockfile committed; CI uses `npm install` (reproducibility caveat).
- `CHANGELOG.md` included in published tarball.
- README example type fix (`StreamRpc<{count:number}>`), secure-ID
  guarantee, timeout/dispose wording.
- Note: full Vitest and registry integration were not independently run
  in the restricted build environment where this entry was prepared;
  verified locally before publication (see RELEASE-HARDENING.md).

## 0.1.0 — release candidate (2026-12-28)

Hardening pass on the initial implementation (32 tests at that point). Peer-depends on `protocol-broker`, which must reach the registry first.

- Streaming companion: RPC lifecycle + event data plane + `totalChunks`
  sequence barrier (order-independent termination detection).
- Producer credit-before-pull (fix-plan-6): generator is never advanced
  beyond granted credit, not even by one lookahead item; window=1
  pull-count and abort-while-parked regression tests.
- Cumulative-watermark credit backpressure (`stream:credit {uptoSeq}`),
  idempotent under duplication/reordering; producer parks at window edge,
  consumer replenishes batched at half-window; credit emission failure fails
  the stream rather than leaving it silently stalled.
- Window validated on both sides and capped at 256; producer validates cumulative
  credit advancement against emitted sequence plus one negotiated window.
- Malformed/unsafe sequence numbers and chunks outside the terminal range fail
  the stream; duplicate and already-delivered chunks are ignored; reorder
  storage remains bounded by the negotiated window.
- Lifecycle RPC timeout disabled by default for long streams;
  `drainTimeoutMs` validated; stream ID generation superseded by secure
  UUIDs above.
- MIT license metadata and LICENSE file included; workspace-local dependency
  removed from package metadata.
- Chunk transfer lists not wired; binary chunks clone.
- `AsyncQueue` bounding is enforced externally by credit flow control,
  not internally.
- Endpoint disposal after the RPC terminal response does not immediately fail
  the consumer because the core endpoint API has no dedicated lifecycle signal;
  use the `signal` option or drain timeout.

### Hardening changes
- Fixed pre-aborted `AbortSignal` cleanup ordering and made stream cleanup idempotent.
- Validated `totalChunks`, sequence bounds, and malformed sequence numbers.
- Enforced producer-side credit window limits and made credit emission failure terminal rather than silently retrying without a bound.
- Made producer iteration race cancellation and request iterator cleanup.
- Added `AsyncQueue.throw()` to fail pending reads and notify cleanup.
- Added regression tests for pre-aborted signals, invalid windows, and queue throw semantics.
- TypeScript build and packed-artifact consumer checks passed; full Vitest suite verified 2026-12-27 (17/17, typecheck clean).
- Added package license metadata and removed the workspace-local development dependency from package metadata.

### Fixed 2026-12-27 (fix-plan-2, verified 14/14 tests, typecheck clean)
- Producer increments seq before emitting the chunk, so synchronous-transport
  credit replenishment cannot false-positive `STREAM_WINDOW_EXCEEDED`
  (deterministic at window=1 before the fix).
- Null/malformed `stream:chunk` and `stream:credit` payloads no longer hang
  the stream (see fix-plan-3: unidentifiable frames are dropped, identified
  malformed frames fail only their own stream).
- Producer iterator `return()` is awaited in `finally` on every exit path
  (credit error, emit failure, abort), so producer cleanup always runs;
  cleanup errors do not mask the stream outcome.
- `drainTimeoutMs` clamped to the setTimeout range.

### Fixed 2026-12-27 (fix-plan-3, verified 17/17 tests, typecheck clean)
- Unidentifiable (null/non-object/no-streamId) chunk/credit frames are
  dropped and reported via endpoint `onError`; they no longer fail every
  stream on the endpoint. Malformed frames for a known streamId still
  fail only that stream.
- Duplicate active producer streamId rejected with `STREAM_EXISTS`
  instead of sharing credit and interleaving chunks. (Consumer streamIds
  are generated internally, so consumer-side duplicates cannot occur.)
- Credit bounds chunk count, not bytes — documented; byte cap via
  endpoint `maxPayloadBytes`, now enforced on inbound chunk events.
- `AsyncQueue.return()` discards buffered values; `throw()` on an
  already-terminal queue resolves instead of producing an unhandled
  rejection.

### Fixed 2026-12-27 (fix-plan-4, verified 20/20 tests, typecheck clean)
- Producer `iterator.next()` rejection after abort wins the race no
  longer escapes as an unhandled rejection (Node crash vector).
- `openStream` checks pre-aborted signal before subscribing and converts
  subscription failure (disposed/closed endpoint) into async stream
  failure — never a synchronous throw.
- `openStream`/`handleStream` keys constrained to `StreamKeys<C>`:
  non-stream RPC keys are compile errors, not `never` input traps.
- `prepack` cleans `dist/` before build; no stale artifacts in tarballs.

### Fixed 2026-12-27 (fix-plan-5, verified 24/24 tests, typecheck clean)
- Credit emit wrapped in `Promise.resolve().then(...)`: a synchronously
  throwing custom endpoint `emit` fails the stream async instead of
  escaping `queue.push()`/`next()`.
- `handleStream` validates the request payload before destructuring:
  null/non-object payloads reject `PROTOCOL_ERROR`, not redacted
  `REMOTE_ERROR`.
- Producer registry setup inside try/finally: an `onEvent` subscribe
  throw (dispose/close race) no longer leaks the streamId in
  `activeProducers` (previously permanent `STREAM_EXISTS`).
- Oversized chunk dropped at dispatch now fails its own stream with
  `PAYLOAD_TOO_LARGE` (via broker per-subscription `onError` context)
  instead of stalling credit indefinitely; same for oversized credit
  frames on the producer. `drainTimer` is `unref`'d where available.

- `openStream` `idleTimeoutMs`: fails `STREAM_IDLE_TIMEOUT` (retryable) when
  no new chunk arrives within the window; resets on accepted chunks,
  validated/clamped, 0 disables, timer unref'd. Duplicate `stream:chunk`
  delivery regression-tested idempotent. 28 tests.

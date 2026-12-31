# Release hardening report — protocol-broker-stream 0.1.0

## Implemented

- Fixed the already-aborted `AbortSignal` path: cleanup handles are initialized before abort handling, cleanup is idempotent, and an already-aborted signal fails the iterator without issuing an RPC.
- Tightened `window` validation to accept only integers from 1 through 256; values are no longer silently clamped.
- Enforced producer-side cumulative credit bounds. A peer cannot advance the exclusive credit watermark beyond `emittedSequenceCount + negotiatedWindow`.
- Made malformed sequence numbers, unsafe sequence values, invalid terminal `totalChunks`, and chunks outside the declared terminal range fail the stream.
- Kept duplicate and already-delivered chunks idempotently ignored; the negotiated credit window bounds out-of-order buffering.
- Made producer iteration race cancellation and request iterator cleanup when cancellation wins.
- Added `AsyncQueue.throw()` so pending reads reject and cleanup is notified.
- Added MIT package metadata and a LICENSE file, included the license in the packed artifact, and removed the workspace-local `file:` development dependency.
- Expanded README and changelog with protocol guarantees and explicit lifecycle limitations.

## Verification performed

- TypeScript source build: passed with TypeScript 5.8.3.
- Consumer declaration/typecheck against the packed tarballs: passed.
- Clean temporary consumer installed both local tarballs: passed.
- Runtime MessageChannel checks: passed for 100 chunks with a window of 4, pre-aborted cancellation, `AsyncQueue.throw()`, and rejection of an excessive producer-side credit watermark.
- `npm pack --ignore-scripts`: passed; tarball contains ESM output, declarations, source, README, and LICENSE.

## Not yet verified / release caveats

- The complete Vitest suite was not run. `npm ci` timed out in this environment and left the test runner unavailable. Regression tests were added, but CI must execute them before publication.
- The lockfile points to the expected registry tarball for `protocol-broker@0.1.0`; the core package must be published first with the matching artifact integrity.
- The core endpoint API does not currently expose a dedicated lifecycle notification after the stream RPC terminal response. Consumers needing immediate teardown should pass an external `AbortSignal`; `drainTimeoutMs` remains the fallback for missing trailing events.
- JavaScript cannot forcibly terminate uncooperative producer code whose iterator `next()` never settles. Producers should observe `ctx.signal`.

## Release recommendation

This is a hardened release candidate, not an unconditional release approval. Run the full Vitest suite and CI/package installation against the published `protocol-broker@0.1.0` before publishing the stream package.

## Release gate update (2026-12-31, local verification)

- Secure UUID stream IDs applied locally; 33-test suite, typecheck, build,
  pack dry-run and consumer smoke re-run locally before publication.
- No lockfile committed; CI uses `npm install --no-audit --no-fund` on
  Node 20/22. Optional: commit lockfile and switch CI to `npm ci`.
- Final gate: publish `protocol-broker` first, verify it from the registry
  in a clean consumer, then publish `protocol-broker-stream` and run a
  combined consumer smoke.
- Uncooperative producer `next()` cannot be forcibly stopped; generator
  cleanup runs on exit paths the runtime can reach.

import {
  BrokerError, ProtocolEndpoint, asBrokerError,
  type EventContract, type RpcContract, type Unsubscribe,
} from "protocol-broker";
import { AsyncQueue } from "./async-queue.js";

export type StreamRpc<Req> = {
  readonly request: { readonly streamId: string; readonly input: Req; readonly window: number };
  readonly response: { readonly totalChunks: number };
};
export type StreamEvents<Chunk = unknown> = {
  readonly "stream:chunk": { readonly streamId: string; readonly seq: number; readonly chunk: Chunk };
  readonly "stream:credit": { readonly streamId: string; readonly uptoSeq: number };
};
export type StreamKeys<C extends RpcContract> = {
  [K in keyof C & string]: C[K] extends StreamRpc<unknown> ? K : never;
}[keyof C & string];
export interface OpenStreamOptions {
  readonly signal?: AbortSignal;
  readonly timeoutMs?: number;
  readonly drainTimeoutMs?: number;
  /** Fail with STREAM_IDLE_TIMEOUT if no new chunk arrives within this
   * window (reset on each accepted chunk). 0/undefined disables. Bounds
   * waiting on a stalled producer that never finishes its RPC. */
  readonly idleTimeoutMs?: number;
  readonly window?: number;
}

function createStreamId(): string {
  const c = globalThis.crypto as Crypto | undefined;
  if (c && typeof c.randomUUID === "function") return c.randomUUID();
  if (c && typeof c.getRandomValues === "function") {
    const bytes = c.getRandomValues(new Uint8Array(16));
    bytes[6] = (bytes[6]! & 0x0f) | 0x40; // version 4
    bytes[8] = (bytes[8]! & 0x3f) | 0x80; // variant 10xx
    const hex = [...bytes].map(b => b.toString(16).padStart(2, "0")).join("");
    return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`;
  }
  throw new BrokerError("CRYPTO_UNAVAILABLE",
    "No secure random source (crypto.randomUUID/getRandomValues) for streamId generation.");
}

export function openStream<
  Out extends RpcContract, In extends RpcContract,
  Ev extends StreamEvents<Chunk> & EventContract,
  K extends StreamKeys<Out>, Chunk = Ev["stream:chunk"]["chunk"],
>(
  endpoint: ProtocolEndpoint<Out, In, Ev>, type: K,
  input: Out[K] extends StreamRpc<infer Req> ? Req : never,
  options: OpenStreamOptions = {},
): AsyncIterableIterator<Chunk> {
  const streamEndpoint = endpoint as unknown as ProtocolEndpoint<Out, In, StreamEvents<Chunk>>;
  const streamId = createStreamId();
  const abort = new AbortController();
  const windowSize = options.window ?? 16;
  if (!Number.isInteger(windowSize) || windowSize < 1 || windowSize > 256) {
    throw new BrokerError("INVALID_OPTION", `window must be an integer between 1 and 256, got ${windowSize}.`);
  }
  const drainTimeoutMs = options.drainTimeoutMs ?? 5_000;
  if (!Number.isFinite(drainTimeoutMs) || drainTimeoutMs < 0) {
    throw new BrokerError("INVALID_TIMEOUT", `drainTimeoutMs must be a non-negative finite number, got ${drainTimeoutMs}.`);
  }
  const idleTimeoutMs = options.idleTimeoutMs ?? 0;
  if (!Number.isFinite(idleTimeoutMs) || idleTimeoutMs < 0) {
    throw new BrokerError("INVALID_TIMEOUT", `idleTimeoutMs must be a non-negative finite number, got ${idleTimeoutMs}.`);
  }

  const outOfOrder = new Map<number, Chunk>();
  let nextSeq = 0;
  let consumed = 0;
  let grantedUpto = windowSize;
  let expectedTotal: number | undefined;
  let drainTimer: ReturnType<typeof setTimeout> | undefined;
  let idleTimer: ReturnType<typeof setTimeout> | undefined;
  let unsubEvent: Unsubscribe = () => {};
  let onExternalAbort: (() => void) | undefined;
  let cleaned = false;

  const cleanup = () => {
    if (cleaned) return;
    cleaned = true;
    if (drainTimer !== undefined) clearTimeout(drainTimer);
    if (idleTimer !== undefined) clearTimeout(idleTimer);
    unsubEvent();
    outOfOrder.clear();
    if (options.signal && onExternalAbort) options.signal.removeEventListener("abort", onExternalAbort);
  };
  const failStream = (err: unknown) => {
    cleanup();
    queue.fail(asBrokerError(err));
    if (!abort.signal.aborted) abort.abort(err);
  };
  const armIdleTimer = () => {
    if (idleTimeoutMs <= 0 || cleaned || queue.closed) return;
    if (idleTimer !== undefined) clearTimeout(idleTimer);
    idleTimer = setTimeout(() => failStream(new BrokerError("STREAM_IDLE_TIMEOUT",
      `No chunk progress for ${idleTimeoutMs}ms (received ${nextSeq}).`,
      { retryable: true })), Math.min(idleTimeoutMs, 2_147_483_647));
    (idleTimer as { unref?: () => void }).unref?.();
  };
  const queue = new AsyncQueue<Chunk>({
    onClose: () => {
      if (!abort.signal.aborted) abort.abort();
      cleanup();
    },
    onConsume: () => {
      consumed++;
      if (grantedUpto - consumed <= windowSize / 2 && !queue.closed) {
        grantedUpto = consumed + windowSize;
        const upto = grantedUpto;
        void Promise.resolve()
          .then(() => streamEndpoint.emit("stream:credit", { streamId, uptoSeq: upto }))
          .catch(err => failStream(err));
      }
    },
  });
  const tryFinish = () => {
    if (queue.closed || expectedTotal === undefined) return;
    if (nextSeq > expectedTotal || [...outOfOrder.keys()].some(seq => seq >= expectedTotal!)) {
      failStream(new BrokerError("PROTOCOL_ERROR", "Received a chunk outside the declared terminal sequence range."));
      return;
    }
    if (nextSeq === expectedTotal) {
      cleanup();
      queue.close();
    }
  };

  onExternalAbort = options.signal ? () => {
    const reason = options.signal?.reason;
    if (!abort.signal.aborted) abort.abort(reason);
    failStream(new BrokerError("ABORTED", "Stream was aborted by caller."));
  } : undefined;

  if (options.signal?.aborted) {
    onExternalAbort?.();
    return queue;
  }
  // Subscribe before issuing the RPC so the first event cannot race subscription setup.
  try {
  unsubEvent = streamEndpoint.onEvent("stream:chunk", msg => {
    if (!msg || typeof msg !== "object" || typeof msg.streamId !== "string") {
      // Unidentifiable frame: cannot attribute it to this stream, so it
      // must not fail this (or every) stream. Throwing routes it to the
      // endpoint onError via the event dispatcher.
      throw new BrokerError("PROTOCOL_ERROR", "Malformed stream:chunk payload.");
    }
    if (msg.streamId !== streamId || queue.closed) return;
    if (!Number.isSafeInteger(msg.seq) || msg.seq < 0) {
      failStream(new BrokerError("PROTOCOL_ERROR", `Invalid chunk sequence number: ${msg.seq}.`));
      return;
    }
    if (msg.seq < nextSeq || outOfOrder.has(msg.seq)) return;
    if (msg.seq >= grantedUpto) {
      failStream(new BrokerError("STREAM_WINDOW_EXCEEDED",
        `Chunk seq ${msg.seq} exceeds granted exclusive watermark ${grantedUpto}.`));
      return;
    }
    if (expectedTotal !== undefined && msg.seq >= expectedTotal) {
      failStream(new BrokerError("PROTOCOL_ERROR", `Chunk seq ${msg.seq} exceeds declared total ${expectedTotal}.`));
      return;
    }
    armIdleTimer(); // new chunk accepted: progress
    if (msg.seq === nextSeq) {
      nextSeq++;
      queue.push(msg.chunk as Chunk);
      while (outOfOrder.has(nextSeq)) {
        const buffered = outOfOrder.get(nextSeq)!;
        outOfOrder.delete(nextSeq);
        nextSeq++;
        queue.push(buffered);
      }
      tryFinish();
    } else {
      // The producer's credit window bounds the maximum possible reorder buffer.
      outOfOrder.set(msg.seq, msg.chunk as Chunk);
    }
  }, {
    onError: (err, context) => {
      // A chunk dropped at dispatch (PAYLOAD_TOO_LARGE) would otherwise
      // stall credit forever: fail this stream, only if it is ours.
      const payload = context.payload as { streamId?: unknown } | null;
      if (err instanceof BrokerError && err.code === "PAYLOAD_TOO_LARGE"
        && payload && payload.streamId === streamId && !queue.closed) {
        failStream(err);
      }
    },
  });
  } catch (err) {
    failStream(err); // disposed/closed endpoint: async failure, never sync throw
    return queue;
  }

  if (options.signal && onExternalAbort) {
    options.signal.addEventListener("abort", onExternalAbort, { once: true });
  }

  armIdleTimer();
  endpoint.broker.request(type as never,
    { streamId, input, window: windowSize } as Out[K]["request"],
    { signal: abort.signal, timeoutMs: options.timeoutMs ?? 0 },
  ).then(res => {
    const total = (res as { totalChunks: number }).totalChunks;
    if (!Number.isSafeInteger(total) || total < 0) {
      failStream(new BrokerError("PROTOCOL_ERROR", `Invalid totalChunks terminal value: ${total}.`));
      return;
    }
    expectedTotal = total;
    tryFinish();
    if (!queue.closed && drainTimeoutMs > 0) {
      drainTimer = setTimeout(() => failStream(new BrokerError("STREAM_INCOMPLETE",
        `Stream ended before receiving all ${expectedTotal} chunks (received ${nextSeq}).`,
        { retryable: true })), Math.min(drainTimeoutMs, 2_147_483_647));
      (drainTimer as { unref?: () => void }).unref?.();
    }
  }, err => failStream(err));
  return queue;
}

// Active producers per endpoint, keyed type + streamId: a duplicate
// streamId must not share credit or interleave chunks into one consumer.
const activeProducers = new WeakMap<object, Set<string>>();

export function handleStream<
  Out extends RpcContract, In extends RpcContract,
  Ev extends StreamEvents<Chunk> & EventContract,
  K extends StreamKeys<In>, Chunk = Ev["stream:chunk"]["chunk"],
>(
  endpoint: ProtocolEndpoint<Out, In, Ev>, type: K,
  producer: (
    input: In[K] extends StreamRpc<infer Req> ? Req : never,
    ctx: { readonly requestId: string; readonly signal: AbortSignal },
  ) => AsyncIterable<Chunk> | Iterable<Chunk>,
): Unsubscribe {
  const streamEndpoint = endpoint as unknown as ProtocolEndpoint<Out, In, StreamEvents<Chunk>>;
  return endpoint.router.handle(type as never, async (rawPayload, ctx) => {
    if (!rawPayload || typeof rawPayload !== "object") {
      throw new BrokerError("PROTOCOL_ERROR", "Invalid stream request payload.");
    }
    const { streamId, input, window } = rawPayload as { streamId: string; input: never; window?: number };
    if (typeof streamId !== "string" || streamId.length === 0) {
      throw new BrokerError("PROTOCOL_ERROR", "Invalid streamId.");
    }
    const windowSize = window ?? 16;
    if (!Number.isInteger(windowSize) || windowSize < 1 || windowSize > 256) {
      throw new BrokerError("INVALID_OPTION", `Invalid stream credit window: ${windowSize}.`);
    }
    let producers = activeProducers.get(endpoint);
    if (!producers) { producers = new Set(); activeProducers.set(endpoint, producers); }
    const producerKey = `${type}\u0000${streamId}`;
    if (producers.has(producerKey)) {
      throw new BrokerError("STREAM_EXISTS", `A producer is already active for streamId ${streamId}.`);
    }
    // Watermarks are exclusive: initially [0, windowSize) may be emitted.
    let grantedUpto = windowSize;
    let seq = 0;
    let wake: (() => void) | undefined;
    let creditError: BrokerError | undefined;
    let resolveAborted!: () => void;
    const aborted = new Promise<void>(resolve => { resolveAborted = resolve; });
    const onAbort = () => { wake?.(); wake = undefined; resolveAborted(); };
    let unsubCredit: Unsubscribe = () => {};
    let iterator: AsyncIterator<Chunk> | undefined;
    let exhausted = false;
    try {
    producers.add(producerKey);
    unsubCredit = streamEndpoint.onEvent("stream:credit", msg => {
      if (!msg || typeof msg !== "object" || typeof msg.streamId !== "string") {
        throw new BrokerError("PROTOCOL_ERROR", "Malformed stream:credit payload.");
      }
      if (msg.streamId !== streamId || ctx.signal.aborted || creditError) return;
      if (!Number.isSafeInteger(msg.uptoSeq) || msg.uptoSeq < 0) {
        creditError = new BrokerError("PROTOCOL_ERROR", "Invalid stream credit watermark.");
      } else if (msg.uptoSeq > grantedUpto) {
        // A receiver may only extend credit by at most one negotiated window
        // beyond the number of chunks already emitted.
        if (msg.uptoSeq > seq + windowSize) {
          creditError = new BrokerError("STREAM_WINDOW_EXCEEDED",
            `Credit watermark ${msg.uptoSeq} exceeds producer bound ${seq + windowSize}.`);
        } else {
          grantedUpto = msg.uptoSeq;
        }
      }
      wake?.();
      wake = undefined;
    }, {
      onError: (err, context) => {
        const payload = context.payload as { streamId?: unknown } | null;
        if (err instanceof BrokerError && err.code === "PAYLOAD_TOO_LARGE"
          && payload && payload.streamId === streamId && !creditError) {
          creditError = err;
          wake?.();
          wake = undefined;
        }
      },
    });
    ctx.signal.addEventListener("abort", onAbort, { once: true });

      const source = producer(input, ctx);
      iterator = (async function* () {
        yield* source as AsyncIterable<Chunk> & Iterable<Chunk>;
      })();
      while (!ctx.signal.aborted) {
        if (creditError) throw creditError;
        // Credit before pull: the generator must not be advanced beyond
        // the receiver's granted window, not even by one lookahead item.
        // Done detection therefore also waits for credit; the consumer
        // grants an initial window and replenishes on consumption, so
        // an exhausted producer is always eventually released.
        while (seq >= grantedUpto && !ctx.signal.aborted) {
          await Promise.race([
            new Promise<void>(resolve => { wake = resolve; }),
            aborted,
          ]);
          if (creditError) throw creditError;
        }
        if (ctx.signal.aborted) break;
        const pendingNext = iterator.next().then(value => ({ kind: "next" as const, value }));
        pendingNext.catch(() => {}); // abort may win the race; late rejection must not crash Node
        const outcome = await Promise.race([
          pendingNext,
          aborted.then(() => ({ kind: "aborted" as const })),
        ]);
        if (outcome.kind === "aborted") break;
        if (creditError) throw creditError;
        if (outcome.value.done) { exhausted = true; break; }
        // Increment before emit: on a synchronous transport the consumer's
        // credit replenishment can re-enter before emit returns, and the
        // producer credit bound is seq + windowSize.
        const chunkSeq = seq++;
        await streamEndpoint.emit("stream:chunk", { streamId, seq: chunkSeq, chunk: outcome.value.value } as Ev["stream:chunk"]);
      }
      if (creditError) throw creditError;
    } finally {
      producers.delete(producerKey);
      if (iterator && !exhausted) {
        try { await iterator.return?.(); } catch { /* producer cleanup errors do not mask stream outcome */ }
      }
      unsubCredit();
      ctx.signal.removeEventListener("abort", onAbort);
      wake?.();
      wake = undefined;
    }
    return { totalChunks: seq } as In[K]["response"];
  });
}

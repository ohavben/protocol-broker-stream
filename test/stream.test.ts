import { describe, expect, it } from "vitest";
import { MessagePortTransport, ProtocolEndpoint, type Transport } from "protocol-broker";
import { AsyncQueue, handleStream, openStream, type StreamEvents, type StreamRpc } from "../src/index.js";

type TestRpc = {
  range: StreamRpc<{ count: number }>;
  failing: StreamRpc<Record<string, never>>;
};

type TestEvents = StreamEvents<number>;

describe("AsyncQueue", () => {
  it("delivers pushed values in FIFO order and closes cleanly", async () => {
    const q = new AsyncQueue<number>();
    q.push(1);
    q.push(2);
    const pending = q.next();
    q.push(3);
    q.close();

    expect(await pending).toEqual({ value: 1, done: false });
    expect(await q.next()).toEqual({ value: 2, done: false });
    expect(await q.next()).toEqual({ value: 3, done: false });
    expect(await q.next()).toEqual({ value: undefined, done: true });
  });

  it("settles pending reads and invokes cleanup when the iterator throws", async () => {
    let closedCount = 0;
    const q = new AsyncQueue<number>({ onClose: () => { closedCount++; } });
    const pending = q.next();
    const failure = new Error("consumer failed");
    await expect(q.throw(failure)).rejects.toBe(failure);
    await expect(pending).rejects.toBe(failure);
    expect(closedCount).toBe(1);
    expect(q.closed).toBe(true);
  });

  it("triggers onClose once when consumer breaks early", async () => {
    let closedCount = 0;
    const q = new AsyncQueue<number>({ onClose: () => { closedCount++; } });
    q.push(10);
    q.push(20);

    const seen: number[] = [];
    for await (const item of q) {
      seen.push(item);
      break;
    }

    expect(seen).toEqual([10]);
    expect(closedCount).toBe(1);
    expect(q.closed).toBe(true);
  });
});

describe("openStream & handleStream", () => {
  it("handles an already-aborted signal without issuing a request", async () => {
    const { port1, port2 } = new MessageChannel();
    const client = new ProtocolEndpoint<TestRpc, TestRpc, TestEvents>(new MessagePortTransport(port1));
    const server = new ProtocolEndpoint<TestRpc, TestRpc, TestEvents>(new MessagePortTransport(port2));
    const controller = new AbortController();
    controller.abort();
    const stream = openStream(client, "range", { count: 1 }, { signal: controller.signal });
    await expect(stream.next()).rejects.toMatchObject({ code: "ABORTED" });
    expect(client.broker.pendingCount).toBe(0);
    client.dispose();
    server.dispose();
  });

  it("rejects invalid window configuration instead of silently clamping it", async () => {
    const { port1, port2 } = new MessageChannel();
    const client = new ProtocolEndpoint<TestRpc, TestRpc, TestEvents>(new MessagePortTransport(port1));
    const server = new ProtocolEndpoint<TestRpc, TestRpc, TestEvents>(new MessagePortTransport(port2));
    expect(() => openStream(client, "range", { count: 1 }, { window: 257 })).toThrow();
    client.dispose();
    server.dispose();
  });

  it("streams items end-to-end over MessageChannel", async () => {
    const { port1, port2 } = new MessageChannel();
    const client = new ProtocolEndpoint<TestRpc, TestRpc, TestEvents>(new MessagePortTransport(port1));
    const server = new ProtocolEndpoint<TestRpc, TestRpc, TestEvents>(new MessagePortTransport(port2));

    handleStream(server, "range", async function* ({ count }) {
      for (let i = 0; i < count; i++) {
        yield i * 10;
      }
    });

    const collected: number[] = [];
    for await (const n of openStream(client, "range", { count: 4 })) {
      collected.push(n);
    }

    expect(collected).toEqual([0, 10, 20, 30]);
    client.dispose();
    server.dispose();
  });

  it("reorders out-of-order chunks and waits for totalChunks barrier", async () => {
    const serverListeners = new Set<(m: unknown) => void>();
    const clientListeners = new Set<(m: unknown) => void>();
    const heldFrames: unknown[] = [];

    const clientTransport: Transport = {
      send: m => serverListeners.forEach(h => h(m)),
      onMessage: h => { clientListeners.add(h); return () => clientListeners.delete(h); },
      onClose: () => () => {},
    };
    const serverTransport: Transport = {
      send: m => {
        // Hold chunk seq=0 while letting seq=1, seq=2, and the RPC response pass first
        const frame = m as { kind?: string; payload?: { seq?: number } };
        if (frame.kind === "event" && frame.payload?.seq === 0) {
          heldFrames.push(m);
          return;
        }
        clientListeners.forEach(h => h(m));
      },
      onMessage: h => { serverListeners.add(h); return () => serverListeners.delete(h); },
      onClose: () => () => {},
    };

    const client = new ProtocolEndpoint<TestRpc, TestRpc, TestEvents>(clientTransport);
    const server = new ProtocolEndpoint<TestRpc, TestRpc, TestEvents>(serverTransport);

    handleStream(server, "range", function* ({ count }) {
      for (let i = 0; i < count; i++) yield i + 1;
    });

    const iter = openStream(client, "range", { count: 3 });

    // Allow RPC + seq=1 + seq=2 + response({ totalChunks: 3 }) to settle while seq=0 is held
    await new Promise(r => setTimeout(r, 20));
    expect(heldFrames).toHaveLength(1);

    // Release held seq=0 chunk; all 3 items should now drain in exact order 1, 2, 3
    clientListeners.forEach(h => h(heldFrames[0]));

    const results: number[] = [];
    for await (const val of iter) results.push(val);
    expect(results).toEqual([1, 2, 3]);
  });

  it("cancels remote producer when consumer breaks out of loop", async () => {
    const { port1, port2 } = new MessageChannel();
    const client = new ProtocolEndpoint<TestRpc, TestRpc, TestEvents>(new MessagePortTransport(port1));
    const server = new ProtocolEndpoint<TestRpc, TestRpc, TestEvents>(new MessagePortTransport(port2));

    let abortedOnServer = false;
    handleStream(server, "range", async function* (_req, ctx) {
      let i = 0;
      while (!ctx.signal.aborted) {
        yield i++;
        await new Promise(r => setTimeout(r, 5));
      }
      abortedOnServer = true;
    });

    const got: number[] = [];
    for await (const val of openStream(client, "range", { count: 100 })) {
      got.push(val);
      if (got.length === 2) break;
    }

    await new Promise(r => setTimeout(r, 30));
    expect(got).toEqual([0, 1]);
    expect(abortedOnServer).toBe(true);

    client.dispose();
    server.dispose();
  });
});

describe("credit backpressure", () => {
  it("rejects a producer-side credit watermark that exceeds the negotiated bound", async () => {
    const channel = new MessageChannel();
    const baseClient = new MessagePortTransport(channel.port1 as never);
    let streamId: string | undefined;
    const clientTransport: Transport = {
      send: message => {
        const frame = message as { kind?: string; payload?: { streamId?: string } };
        if (frame.kind === "request" && frame.payload?.streamId) streamId = frame.payload.streamId;
        return baseClient.send(message);
      },
      onMessage: handler => baseClient.onMessage(handler),
      onClose: handler => baseClient.onClose(handler),
    };
    const client = new ProtocolEndpoint<TestRpc, TestRpc, TestEvents>(clientTransport);
    const server = new ProtocolEndpoint<TestRpc, TestRpc, TestEvents>(new MessagePortTransport(channel.port2 as never));
    handleStream(server, "range", async function* () {
      let i = 0;
      while (true) yield i++;
    });

    const stream = openStream(client, "range", { count: 1 }, { window: 4 });
    expect((await stream.next()).value).toBe(0);
    expect(streamId).toBeTruthy();
    await client.emit("stream:credit", { streamId: streamId!, uptoSeq: 1_000_000 });
    expect((await stream.next()).value).toBe(1);
    expect((await stream.next()).value).toBe(2);
    expect((await stream.next()).value).toBe(3);
    await expect(stream.next()).rejects.toMatchObject({ code: "STREAM_WINDOW_EXCEEDED" });
    client.dispose();
    server.dispose();
    channel.port1.close();
    channel.port2.close();
  });

  it("producer parks at window until consumer consumes", async () => {
    const channel = new MessageChannel();
    const a = new ProtocolEndpoint<TestRpc, TestRpc, TestEvents>(new MessagePortTransport(channel.port1 as never));
    const b = new ProtocolEndpoint<TestRpc, TestRpc, TestEvents>(new MessagePortTransport(channel.port2 as never));
    let produced = 0;
    handleStream(b, "range", async function* ({ count }) {
      for (let i = 0; i < count; i++) { produced++; yield i; }
    });
    const stream = openStream(a, "range", { count: 100 }, { window: 4 });
    await new Promise(r => setTimeout(r, 50));
    expect(produced).toBeLessThanOrEqual(5); // window + 1 in generator hand
    const seen: number[] = [];
    for await (const v of stream) seen.push(v);
    expect(seen).toHaveLength(100);
    expect(seen[99]).toBe(99);
    channel.port1.close(); channel.port2.close();
  });
});

describe("hardening round 11", () => {
  it("window=1 streams complete", async () => {
    const channel = new MessageChannel();
    const a = new ProtocolEndpoint<TestRpc, TestRpc, TestEvents>(new MessagePortTransport(channel.port1 as never));
    const b = new ProtocolEndpoint<TestRpc, TestRpc, TestEvents>(new MessagePortTransport(channel.port2 as never));
    handleStream(b, "range", async function* ({ count }) { for (let i = 0; i < count; i++) yield i; });
    const seen: number[] = [];
    for await (const v of openStream(a, "range", { count: 20 }, { window: 1 })) seen.push(v);
    expect(seen).toHaveLength(20);
    channel.port1.close(); channel.port2.close();
  });
});

describe("fix-plan-2 stream", () => {
  function syncPair(): [Transport, Transport] {
    const la = new Set<(m: unknown) => void>();
    const lb = new Set<(m: unknown) => void>();
    return [
      { send: m => { lb.forEach(h => h(m)); }, onMessage: h => { la.add(h); return () => { la.delete(h); }; } },
      { send: m => { la.forEach(h => h(m)); }, onMessage: h => { lb.add(h); return () => { lb.delete(h); }; } },
    ];
  }

  it("window=1 completes over a synchronous transport", async () => {
    const [a, b] = syncPair();
    const client = new ProtocolEndpoint<TestRpc, TestRpc, TestEvents>(a);
    const server = new ProtocolEndpoint<TestRpc, TestRpc, TestEvents>(b);
    handleStream(server, "range", async function* ({ count }) {
      for (let i = 0; i < count; i++) yield i;
    });
    const seen: number[] = [];
    for await (const v of openStream(client, "range", { count: 20 }, { window: 1 })) seen.push(v);
    expect(seen).toEqual(Array.from({ length: 20 }, (_, i) => i));
  });

  it("null stream:chunk payload is dropped, not cross-killing the stream", async () => {
    const [a, b] = syncPair();
    const client = new ProtocolEndpoint<TestRpc, TestRpc, TestEvents>(a);
    const server = new ProtocolEndpoint<TestRpc, TestRpc, TestEvents>(b);
    handleStream(server, "range", async function* () { yield 1; });
    const stream = openStream(client, "range", { count: 1 }, { window: 4, drainTimeoutMs: 60_000 });
    const consuming = (async () => { const seen: number[] = []; for await (const v of stream) seen.push(v); return seen; })();
    b.send({ protocol: "protocol-broker/1", kind: "event", type: "stream:chunk", payload: null });
    await expect(consuming).resolves.toEqual([1]);
  });

  it("null credit payload does not kill producer; abort cleanup still runs", async () => {
    const [a, b] = syncPair();
    const client = new ProtocolEndpoint<TestRpc, TestRpc, TestEvents>(a);
    const server = new ProtocolEndpoint<TestRpc, TestRpc, TestEvents>(b);
    let cleaned = false;
    let streamId: string | undefined;
    handleStream(server, "range", async function* () {
      try {
        let i = 0;
        while (true) yield i++;
      } finally { cleaned = true; }
    });
    server.router.handle("capture" as never, async () => "ok");
    const stream = openStream(client, "range", { count: 100 }, { window: 1, drainTimeoutMs: 60_000 });
    await new Promise(r => setTimeout(r, 20));
    // malformed credit: unidentifiable frame must not kill the producer
    a.send({ protocol: "protocol-broker/1", kind: "event", type: "stream:credit", payload: null });
    await new Promise(r => setTimeout(r, 50));
    expect(cleaned).toBe(false);
    void streamId;
    await stream.return(undefined as never).catch(() => {});
    await new Promise(r => setTimeout(r, 50));
    expect(cleaned).toBe(true);
  });
});

describe("fix-plan-3 stream", () => {
  it("AsyncQueue return() discards buffered values; throw() on closed resolves", async () => {
    const q = new AsyncQueue<number>();
    q.push(1); q.push(2);
    await q.return();
    expect(await q.next()).toEqual({ value: undefined, done: true });
    await expect(q.throw(new Error("late"))).resolves.toEqual({ value: undefined, done: true });
  });

  it("duplicate streamId producer is rejected STREAM_EXISTS", async () => {
    const { port1, port2 } = new MessageChannel();
    const client = new ProtocolEndpoint<TestRpc, TestRpc, TestEvents>(new MessagePortTransport(port1));
    const server = new ProtocolEndpoint<TestRpc, TestRpc, TestEvents>(new MessagePortTransport(port2));
    handleStream(server, "range", async function* () {
      let i = 0;
      while (true) { yield i++; await new Promise(r => setTimeout(r, 5)); }
    });
    const req = { streamId: "dup", input: { count: 1 }, window: 1 };
    const first = client.broker.request("range", req as never, { timeoutMs: 0 });
    first.catch(() => {});
    await new Promise(r => setTimeout(r, 30));
    await expect(client.broker.request("range", req as never, { timeoutMs: 0 }))
      .rejects.toMatchObject({ code: "STREAM_EXISTS" });
    client.dispose(); server.dispose();
    port1.close(); port2.close();
  });

  it("one null chunk frame does not kill either of two concurrent streams", async () => {
    const { port1, port2 } = new MessageChannel();
    const client = new ProtocolEndpoint<TestRpc, TestRpc, TestEvents>(new MessagePortTransport(port1));
    const server = new ProtocolEndpoint<TestRpc, TestRpc, TestEvents>(new MessagePortTransport(port2));
    handleStream(server, "range", async function* ({ count }) {
      for (let i = 0; i < count; i++) yield i;
    });
    const collect = async (n: number) => {
      const seen: number[] = [];
      for await (const v of openStream(client, "range", { count: n })) seen.push(v);
      return seen;
    };
    const both = Promise.all([collect(3), collect(4)]);
    // Inject unidentifiable frame mid-flight via raw port.
    port2.postMessage({ protocol: "protocol-broker/1", kind: "event", type: "stream:chunk", payload: null });
    await expect(both).resolves.toEqual([[0, 1, 2], [0, 1, 2, 3]]);
    client.dispose(); server.dispose();
    port1.close(); port2.close();
  });
});

describe("fix-plan-4 stream", () => {
  it("openStream on disposed endpoint fails async, never throws sync", async () => {
    const { port1, port2 } = new MessageChannel();
    const client = new ProtocolEndpoint<TestRpc, TestRpc, TestEvents>(new MessagePortTransport(port1));
    client.dispose();
    const stream = openStream(client, "range", { count: 1 });
    await expect(stream.next()).rejects.toMatchObject({ code: expect.any(String) });
    port2.close();
  });

  it("pre-aborted signal wins over disposed endpoint (ABORTED)", async () => {
    const { port1, port2 } = new MessageChannel();
    const client = new ProtocolEndpoint<TestRpc, TestRpc, TestEvents>(new MessagePortTransport(port1));
    client.dispose();
    const ac = new AbortController();
    ac.abort();
    const stream = openStream(client, "range", { count: 1 }, { signal: ac.signal });
    await expect(stream.next()).rejects.toMatchObject({ code: "ABORTED" });
    port2.close();
  });

  it("producer next() rejecting after abort does not unhandled-reject", async () => {
    const { port1, port2 } = new MessageChannel();
    const client = new ProtocolEndpoint<TestRpc, TestRpc, TestEvents>(new MessagePortTransport(port1));
    const server = new ProtocolEndpoint<TestRpc, TestRpc, TestEvents>(new MessagePortTransport(port2));
    let rejectNext!: (e: Error) => void;
    handleStream(server, "range", () => ({
      [Symbol.asyncIterator]() {
        return {
          next: () => new Promise<IteratorResult<number>>((_res, rej) => { rejectNext = rej; }),
          return: async () => {
            rejectNext(new Error("cursor aborted"));
            return { value: undefined, done: true } as IteratorResult<number>;
          },
        };
      },
    }));
    const ac = new AbortController();
    const stream = openStream(client, "range", { count: 1 }, { signal: ac.signal });
    const pending = stream.next();
    await new Promise(r => setTimeout(r, 30));
    ac.abort();
    await expect(pending).rejects.toMatchObject({ code: "ABORTED" });
    await new Promise(r => setTimeout(r, 30)); // late rejection lands here; vitest fails on unhandled
    client.dispose(); server.dispose();
  });
});

describe("fix-plan-5 stream", () => {
  it("oversized chunk fails stream PAYLOAD_TOO_LARGE instead of stalling credit", async () => {
    const { port1, port2 } = new MessageChannel();
    const client = new ProtocolEndpoint<TestRpc, TestRpc, StreamEvents<string>>(
      new MessagePortTransport(port1), { maxPayloadBytes: 64 });
    const server = new ProtocolEndpoint<TestRpc, TestRpc, StreamEvents<string>>(new MessagePortTransport(port2));
    handleStream(server, "range", async function* () { yield "x".repeat(500); yield "y"; });
    const stream = openStream(client, "range", { count: 2 }, { window: 1 });
    await expect(stream.next()).rejects.toMatchObject({ code: "PAYLOAD_TOO_LARGE" });
    client.dispose(); server.dispose();
  });

  it("null stream request payload rejects PROTOCOL_ERROR, not redacted REMOTE_ERROR", async () => {
    const { port1, port2 } = new MessageChannel();
    const client = new ProtocolEndpoint<TestRpc, TestRpc, TestEvents>(new MessagePortTransport(port1));
    const server = new ProtocolEndpoint<TestRpc, TestRpc, TestEvents>(new MessagePortTransport(port2));
    handleStream(server, "range", async function* () { yield 1; });
    await expect(client.broker.request("range", null as never))
      .rejects.toMatchObject({ code: "PROTOCOL_ERROR" });
    client.dispose(); server.dispose();
  });

  it("onEvent throw during producer setup does not leak streamId", async () => {
    const { port1, port2 } = new MessageChannel();
    const client = new ProtocolEndpoint<TestRpc, TestRpc, TestEvents>(new MessagePortTransport(port1));
    const server = new ProtocolEndpoint<TestRpc, TestRpc, TestEvents>(new MessagePortTransport(port2));
    handleStream(server, "range", async function* () { yield 7; });
    const realOnEvent = server.onEvent.bind(server);
    (server as { onEvent: unknown }).onEvent = () => { throw new Error("subscribe boom"); };
    await expect(client.broker.request("range",
      { streamId: "leak-check", input: { count: 1 }, window: 16 }))
      .rejects.toMatchObject({ code: "REMOTE_ERROR" });
    (server as { onEvent: unknown }).onEvent = realOnEvent;
    const res = await client.broker.request("range",
      { streamId: "leak-check", input: { count: 1 }, window: 16 });
    expect(res.totalChunks).toBe(1);
    client.dispose(); server.dispose();
  });

  it("sync-throwing credit emit fails stream async, not inside push/next", async () => {
    const { port1, port2 } = new MessageChannel();
    const client = new ProtocolEndpoint<TestRpc, TestRpc, TestEvents>(new MessagePortTransport(port1));
    const server = new ProtocolEndpoint<TestRpc, TestRpc, TestEvents>(new MessagePortTransport(port2));
    handleStream(server, "range", async function* () { yield 1; yield 2; yield 3; });
    (client as { emit: unknown }).emit = () => { throw new Error("emit boom"); };
    const stream = openStream(client, "range", { count: 3 }, { window: 1 });
    await expect(stream.next()).resolves.toEqual({ value: 1, done: false });
    await expect(stream.next()).rejects.toThrow("emit boom");
    client.dispose(); server.dispose();
  });
});

describe("idle timeout + duplicate delivery", () => {
  it("duplicate stream:chunk delivery is idempotent (delivered once, in order)", async () => {
    const la = new Set<(m: unknown) => void>();
    const lb = new Set<(m: unknown) => void>();
    const clientT: Transport = {
      send: m => lb.forEach(h => h(m)),
      onMessage: h => { la.add(h); return () => { la.delete(h); }; },
    };
    const serverT: Transport = {
      // Duplicate every chunk frame: seq already delivered and seq buffered.
      send: m => {
        la.forEach(h => h(m));
        const f = m as { kind?: string; type?: string };
        if (f.kind === "event" && f.type === "stream:chunk") la.forEach(h => h(m));
      },
      onMessage: h => { lb.add(h); return () => { lb.delete(h); }; },
    };
    const client = new ProtocolEndpoint<TestRpc, TestRpc, TestEvents>(clientT);
    const server = new ProtocolEndpoint<TestRpc, TestRpc, TestEvents>(serverT);
    handleStream(server, "range", async function* ({ count }) {
      for (let i = 0; i < count; i++) yield i;
    });
    const seen: number[] = [];
    for await (const v of openStream(client, "range", { count: 10 }, { window: 4 })) seen.push(v);
    expect(seen).toEqual([0, 1, 2, 3, 4, 5, 6, 7, 8, 9]);
    client.dispose(); server.dispose();
  });

  it("stalled producer (never finishes, missing seq) fails STREAM_IDLE_TIMEOUT", async () => {
    const { port1, port2 } = new MessageChannel();
    const client = new ProtocolEndpoint<TestRpc, TestRpc, TestEvents>(new MessagePortTransport(port1));
    const server = new ProtocolEndpoint<TestRpc, TestRpc, TestEvents>(new MessagePortTransport(port2));
    handleStream(server, "range", async function* () {
      yield 1;
      await new Promise(r => setTimeout(r, 60_000)); // stall: RPC never resolves
      yield 2;
    });
    const stream = openStream(client, "range", { count: 2 }, { idleTimeoutMs: 80 });
    await expect(stream.next()).resolves.toEqual({ value: 1, done: false });
    await expect(stream.next()).rejects.toMatchObject({ code: "STREAM_IDLE_TIMEOUT" });
    client.dispose(); server.dispose();
  });

  it("idle timer resets on chunk progress; slow-but-steady stream completes", async () => {
    const { port1, port2 } = new MessageChannel();
    const client = new ProtocolEndpoint<TestRpc, TestRpc, TestEvents>(new MessagePortTransport(port1));
    const server = new ProtocolEndpoint<TestRpc, TestRpc, TestEvents>(new MessagePortTransport(port2));
    handleStream(server, "range", async function* ({ count }) {
      for (let i = 0; i < count; i++) {
        await new Promise(r => setTimeout(r, 30));
        yield i;
      }
    });
    const seen: number[] = [];
    for await (const v of openStream(client, "range", { count: 5 }, { idleTimeoutMs: 120 })) seen.push(v);
    expect(seen).toEqual([0, 1, 2, 3, 4]);
    client.dispose(); server.dispose();
  });

  it("invalid idleTimeoutMs rejected; 0 disables", async () => {
    const { port1, port2 } = new MessageChannel();
    const client = new ProtocolEndpoint<TestRpc, TestRpc, TestEvents>(new MessagePortTransport(port1));
    const server = new ProtocolEndpoint<TestRpc, TestRpc, TestEvents>(new MessagePortTransport(port2));
    handleStream(server, "range", async function* () { yield 1; });
    expect(() => openStream(client, "range", { count: 1 }, { idleTimeoutMs: -1 })).toThrow();
    expect(() => openStream(client, "range", { count: 1 }, { idleTimeoutMs: Number.NaN })).toThrow();
    const seen: number[] = [];
    for await (const v of openStream(client, "range", { count: 1 }, { idleTimeoutMs: 0 })) seen.push(v);
    expect(seen).toEqual([1]);
    client.dispose(); server.dispose();
  });
});

describe("credit before pull (fix-plan-6)", () => {
  const tick = () => new Promise(r => setTimeout(r, 20));

  it("window=1: generator pulls never exceed granted credit", async () => {
    const { port1, port2 } = new MessageChannel();
    const client = new ProtocolEndpoint<TestRpc, TestRpc, TestEvents>(new MessagePortTransport(port1));
    const server = new ProtocolEndpoint<TestRpc, TestRpc, TestEvents>(new MessagePortTransport(port2));
    let pulls = 0;
    handleStream(server, "range", async function* ({ count }) {
      for (let i = 0; i < count; i++) { pulls++; yield i; }
    });
    const stream = openStream(client, "range", { count: 3 }, { window: 1 });
    await expect(stream.next()).resolves.toEqual({ value: 0, done: false });
    await tick();
    // One consumed -> credit granted upto 2 -> at most 2 pulls, never 3rd lookahead.
    expect(pulls).toBeLessThanOrEqual(2);
    await expect(stream.next()).resolves.toEqual({ value: 1, done: false });
    await tick();
    expect(pulls).toBeLessThanOrEqual(3);
    await expect(stream.next()).resolves.toEqual({ value: 2, done: false });
    await expect(stream.next()).resolves.toEqual({ value: undefined, done: true });
    client.dispose(); server.dispose();
  });

  it("window=1 before any consumption: exactly one pull (no lookahead)", async () => {
    const { port1, port2 } = new MessageChannel();
    const client = new ProtocolEndpoint<TestRpc, TestRpc, TestEvents>(new MessagePortTransport(port1));
    const server = new ProtocolEndpoint<TestRpc, TestRpc, TestEvents>(new MessagePortTransport(port2));
    let pulls = 0;
    handleStream(server, "range", async function* ({ count }) {
      for (let i = 0; i < count; i++) { pulls++; yield i; }
    });
    const stream = openStream(client, "range", { count: 5 }, { window: 1 });
    await tick();
    expect(pulls).toBe(1);
    await stream.return(undefined);
    client.dispose(); server.dispose();
  });

  it("abort while producer parked on credit: generator cleaned up, no further pulls", async () => {
    const { port1, port2 } = new MessageChannel();
    const client = new ProtocolEndpoint<TestRpc, TestRpc, TestEvents>(new MessagePortTransport(port1));
    const server = new ProtocolEndpoint<TestRpc, TestRpc, TestEvents>(new MessagePortTransport(port2));
    let pulls = 0;
    let cleaned = false;
    handleStream(server, "range", async function* ({ count }) {
      try {
        for (let i = 0; i < count; i++) { pulls++; yield i; }
      } finally { cleaned = true; }
    });
    const controller = new AbortController();
    const stream = openStream(client, "range", { count: 100 }, { window: 1, signal: controller.signal });
    await expect(stream.next()).resolves.toEqual({ value: 0, done: false });
    await tick(); // producer emits seq 1 into queue, parks before pull 3
    const pullsAtPark = pulls;
    expect(pullsAtPark).toBeLessThanOrEqual(2);
    controller.abort();
    await expect(stream.next()).rejects.toMatchObject({ code: "ABORTED" });
    await tick();
    expect(cleaned).toBe(true);
    expect(pulls).toBe(pullsAtPark);
    client.dispose(); server.dispose();
  });

  it("exhausted producer at exact window boundary completes (done after credit)", async () => {
    const { port1, port2 } = new MessageChannel();
    const client = new ProtocolEndpoint<TestRpc, TestRpc, TestEvents>(new MessagePortTransport(port1));
    const server = new ProtocolEndpoint<TestRpc, TestRpc, TestEvents>(new MessagePortTransport(port2));
    handleStream(server, "range", async function* () { yield 42; });
    const seen: number[] = [];
    for await (const v of openStream(client, "range", { count: 1 }, { window: 1 })) seen.push(v);
    expect(seen).toEqual([42]);
    client.dispose(); server.dispose();
  });

  it("stream correlation ID is a secure UUID over MessageChannel", async () => {
    const { port1, port2 } = new MessageChannel();
    const base = new MessagePortTransport(port1);
    let captured: unknown;
    const clientTransport: Transport = {
      send: message => {
        const m = message as { kind?: string; payload?: { streamId?: unknown } };
        if (m.kind === "request" && m.payload?.streamId !== undefined) captured = m.payload.streamId;
        return base.send(message);
      },
      onMessage: h => base.onMessage(h),
      onClose: h => base.onClose(h),
    };
    const client = new ProtocolEndpoint<TestRpc, TestRpc, TestEvents>(clientTransport);
    const server = new ProtocolEndpoint<TestRpc, TestRpc, TestEvents>(new MessagePortTransport(port2));
    handleStream(server, "range", async function* () { yield 1; });
    const seen: number[] = [];
    for await (const v of openStream(client, "range", { count: 1 })) seen.push(v);
    expect(seen).toEqual([1]);
    expect(captured).toMatch(/^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/);
    client.dispose(); server.dispose();
  });
});

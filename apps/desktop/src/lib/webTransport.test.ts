import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

/** Minimal stand-in for the browser WebSocket the web build talks to apps/server over. */
class FakeSocket {
  static last: FakeSocket;
  sent: { id: number; cmd: string; args: Record<string, unknown> }[] = [];
  onopen?: () => void;
  onmessage?: (m: { data: string }) => void;
  onclose?: () => void;
  constructor(readonly url: string) {
    FakeSocket.last = this;
    queueMicrotask(() => this.onopen?.());
  }
  send(data: string): void {
    this.sent.push(JSON.parse(data));
  }
  push(frame: unknown): void {
    this.onmessage?.({ data: JSON.stringify(frame) });
  }
}

const tick = () => new Promise((r) => setTimeout(r, 0));

describe("web transport (VITE_WEB=1)", () => {
  beforeEach(() => {
    vi.resetModules();
    vi.stubEnv("VITE_WEB", "1");
    vi.stubGlobal("WebSocket", FakeSocket);
  });
  afterEach(() => {
    vi.unstubAllEnvs();
    vi.unstubAllGlobals();
  });

  it("sends calls as {id, cmd, args} and resolves / rejects by id", async () => {
    const { ipc, isWeb, NatsStudioError } = await import("@bindings");
    expect(isWeb).toBe(true);

    const info = ipc.app.info();
    await tick();
    const sock = FakeSocket.last;
    expect(sock.url).toMatch(/^ws:\/\/.+\/api\/ws$/);
    const [first] = sock.sent;
    expect(first).toMatchObject({ cmd: "app_info", args: {} });
    sock.push({ id: first!.id, ok: { version: "1" } });
    await expect(info).resolves.toEqual({ version: "1" });

    const ping = ipc.connection.ping("c1");
    await tick();
    const call = sock.sent[1]!;
    expect(call.args).toEqual({ req: { connectionId: "c1" } });
    sock.push({ id: call.id, err: { code: "NOT_FOUND", message: "gone", retriable: false, causes: [] } });
    await expect(ping).rejects.toBeInstanceOf(NatsStudioError);
  });

  it("routes subscription frames to its callback until unsubscribed", async () => {
    const { ipc } = await import("@bindings");
    const got: unknown[] = [];
    const handle = ipc.pubsub.subscribe({ connectionId: "c1", subject: "a.>" }, (e) => got.push(e));
    await tick();
    const sock = FakeSocket.last;
    const sub = sock.sent[0]!;
    const ch = sub.args.onEvent as number;
    sock.push({ id: sub.id, ok: { subscriptionId: "s1" } });
    await handle;

    sock.push({ channel: ch, data: { kind: "ended" } });
    expect(got).toEqual([{ kind: "ended" }]);

    void ipc.pubsub.unsubscribe("s1");
    sock.push({ channel: ch, data: { kind: "ended" } });
    expect(got).toHaveLength(1); // channel closed
  });

  it("delivers app events and rejects in-flight calls when the socket drops", async () => {
    const { ipc, onAppEvent } = await import("@bindings");
    const events: unknown[] = [];
    await onAppEvent((e) => events.push(e));
    await tick();
    const sock = FakeSocket.last;
    sock.push({ event: { topic: "t" } });
    expect(events).toEqual([{ topic: "t" }]);

    const pending = ipc.connection.list();
    await tick();
    sock.onclose?.();
    await expect(pending).rejects.toThrow(/Lost connection/);
  });
});

import { afterEach, beforeEach, describe, expect, test, vi } from "vitest";
import pino from "pino";
import { WebSocket } from "ws";
import { UnsupportedSocksProxyError } from "./network/mac-proxy.js";
import {
  exportPublicKey,
  generateKeyPair,
  openClientSecureChannel,
  type Transport,
} from "@getpaseo/relay/e2ee";
import {
  admitSecuredRelaySocket,
  type SecuredRelaySocket,
} from "./websocket/secure-relay-ingress.js";
import { startRelayTransport, type RelayTransportOptions } from "./relay-transport.js";

function createMockLogger() {
  const messages: { level: "debug" | "info" | "warn" | "error"; args: unknown[] }[] = [];
  const logger = {
    messages,
    child: () => logger,
    debug: (...args: unknown[]) => messages.push({ level: "debug", args }),
    info: (...args: unknown[]) => messages.push({ level: "info", args }),
    warn: (...args: unknown[]) => messages.push({ level: "warn", args }),
    error: (...args: unknown[]) => messages.push({ level: "error", args }),
  };
  return logger;
}

type TestLogger = ReturnType<typeof createMockLogger>;

function hasLogMessage(logger: TestLogger, level: "info" | "warn", message: string): boolean {
  return logger.messages.some((entry) => {
    return entry.level === level && entry.args.some((arg) => arg === message);
  });
}

class FakeRelayWebSocket {
  static readonly CONNECTING = 0;
  static readonly OPEN = 1;
  static readonly CLOSED = 3;

  readyState = FakeRelayWebSocket.CONNECTING;
  sent: Array<string | Uint8Array | ArrayBuffer> = [];
  terminateCalls = 0;
  pingCalls = 0;
  deferSendCompletion = false;
  onSend: ((data: string | Uint8Array | ArrayBuffer) => void) | null = null;
  private readonly listeners = new Map<string, Array<(...args: unknown[]) => void>>();
  private readonly pendingSendCallbacks: Array<(error?: Error) => void> = [];

  constructor(readonly url: string) {}

  on(event: string, listener: (...args: unknown[]) => void) {
    const handlers = this.listeners.get(event) ?? [];
    handlers.push(listener);
    this.listeners.set(event, handlers);
  }

  once(event: string, listener: (...args: unknown[]) => void) {
    const wrapped = (...args: unknown[]) => {
      this.off(event, wrapped);
      listener(...args);
    };
    this.on(event, wrapped);
  }

  close(code?: number, reason?: string) {
    this.readyState = FakeRelayWebSocket.CLOSED;
    this.emit("close", code ?? 1000, reason ?? "");
  }

  terminate() {
    this.terminateCalls += 1;
    this.readyState = FakeRelayWebSocket.CLOSED;
    this.emit("close", 1006, "");
  }

  send(data: string | Uint8Array | ArrayBuffer, callback?: (error?: Error) => void) {
    if (this.readyState !== FakeRelayWebSocket.OPEN) {
      throw new Error(`WebSocket not open (readyState=${this.readyState})`);
    }
    this.sent.push(data);
    this.onSend?.(data);
    if (!callback) return;
    if (this.deferSendCompletion) {
      this.pendingSendCallbacks.push(callback);
      return;
    }
    callback();
  }

  completeNextSend() {
    this.pendingSendCallbacks.shift()?.();
  }

  ping() {
    if (this.readyState !== FakeRelayWebSocket.OPEN) {
      throw new Error(`WebSocket not open (readyState=${this.readyState})`);
    }
    this.pingCalls += 1;
  }

  open() {
    this.readyState = FakeRelayWebSocket.OPEN;
    this.emit("open");
  }

  message(data: unknown, isBinary = data instanceof ArrayBuffer || ArrayBuffer.isView(data)) {
    this.emit("message", data, isBinary);
  }

  pong() {
    this.emit("pong");
  }

  private off(event: string, listener: (...args: unknown[]) => void) {
    const handlers = this.listeners.get(event) ?? [];
    this.listeners.set(
      event,
      handlers.filter((handler) => handler !== listener),
    );
  }

  private emit(event: string, ...args: unknown[]) {
    const handlers = this.listeners.get(event) ?? [];
    for (const handler of handlers.slice()) {
      handler(...args);
    }
  }
}

function createFakeWebSockets() {
  const sockets: FakeRelayWebSocket[] = [];
  return {
    sockets,
    createWebSocket(url: string) {
      const socket = new FakeRelayWebSocket(url);
      sockets.push(socket);
      return socket;
    },
  };
}

describe("relay-transport control lifecycle", () => {
  const controllers: Array<{ stop: () => Promise<void> }> = [];
  let relay: ReturnType<typeof createFakeWebSockets>;

  beforeEach(() => {
    relay = createFakeWebSockets();
  });

  afterEach(async () => {
    await Promise.all(controllers.map((controller) => controller.stop()));
    controllers.length = 0;
    vi.useRealTimers();
  });

  test("backs off after synchronous socket failures, recovers and cancels pending retries", async () => {
    vi.useFakeTimers();
    const logger = createMockLogger();
    let attempts = 0;
    const controller = startRelayTransport({
      logger: logger as unknown as pino.Logger,
      attachSocket: async () => {},
      relayEndpoint: "relay.invalid:443",
      relayUseTls: true,
      serverId: "srv_test",
      createWebSocket(url) {
        attempts++;
        if (attempts !== 3) throw new Error("private proxy input");
        return relay.createWebSocket(url);
      },
    });
    controllers.push(controller);
    expect(attempts).toBe(1);
    expect(hasLogMessage(logger, "warn", "relay_control_connect_failed")).toBe(true);
    expect(JSON.stringify(logger.messages)).not.toContain("private proxy input");
    vi.advanceTimersByTime(999);
    expect(attempts).toBe(1);
    vi.advanceTimersByTime(2000);
    expect(attempts).toBe(2);
    vi.advanceTimersByTime(1);
    const control = relay.sockets[0];
    control.open();
    control.message(JSON.stringify({ type: "sync", connectionIds: [] }));
    expect(hasLogMessage(logger, "info", "relay_control_connected")).toBe(true);
    control.close();
    vi.advanceTimersByTime(1000);
    expect(attempts).toBe(4);
    await controller.stop();
    vi.advanceTimersByTime(60000);
    expect(attempts).toBe(4);
  });

  test("stop cancels the first synchronous SOCKS control failure", async () => {
    vi.useFakeTimers();
    const logger = createMockLogger();
    const createWebSocket = vi.fn(() => {
      throw new UnsupportedSocksProxyError();
    });
    const controller = startRelayTransport({
      logger: logger as unknown as pino.Logger,
      attachSocket: async () => {},
      relayEndpoint: "relay.invalid:443",
      relayUseTls: true,
      serverId: "test",
      createWebSocket,
    });
    controllers.push(controller);
    expect(logger.messages).toContainEqual({
      level: "warn",
      args: [
        { connectionId: 1, reason: new UnsupportedSocksProxyError().message },
        "relay_control_connect_failed",
      ],
    });
    expect(vi.getTimerCount()).toBe(1);
    await controller.stop();
    expect(vi.getTimerCount()).toBe(0);
    vi.advanceTimersByTime(60_000);
    expect(createWebSocket).toHaveBeenCalledTimes(1);
  });

  function startDataSession(
    failures: number,
    attach: RelayTransportOptions["attachSocket"] = async () => {},
  ) {
    vi.useFakeTimers();
    const logger = createMockLogger();
    let remaining = failures;
    const attachSocket = vi.fn(attach);
    const createWebSocket = vi.fn((url: string) => {
      if (new URL(url).searchParams.has("connectionId") && remaining-- > 0)
        throw new Error("private proxy input");
      return relay.createWebSocket(url);
    });
    const controller = startRelayTransport({
      logger: logger as unknown as pino.Logger,
      attachSocket,
      relayEndpoint: "relay.invalid:443",
      relayUseTls: true,
      serverId: "test",
      createWebSocket,
    });
    controllers.push(controller);
    const control = relay.sockets[0];
    control.open();
    const sync = JSON.stringify({ type: "sync", connectionIds: ["client"] });
    control.message(sync);
    expect(hasLogMessage(logger, "warn", "relay_data_connect_failed")).toBe(failures > 0);
    expect(JSON.stringify(logger.messages)).not.toContain("private proxy input");
    return { controller, control, createWebSocket, attachSocket, sync, logger };
  }

  test("recovers from data construction failures after a lone initial sync", () => {
    const { createWebSocket, attachSocket } = startDataSession(2);
    vi.advanceTimersByTime(999);
    expect(createWebSocket).toHaveBeenCalledTimes(2);
    vi.advanceTimersByTime(1);
    expect(createWebSocket).toHaveBeenCalledTimes(3);
    vi.advanceTimersByTime(1999);
    expect(createWebSocket).toHaveBeenCalledTimes(3);
    vi.advanceTimersByTime(1);
    expect(createWebSocket).toHaveBeenCalledTimes(4);
    relay.sockets[1].open();
    expect(attachSocket).toHaveBeenCalledTimes(1);
    vi.advanceTimersByTime(5000);
    expect(createWebSocket).toHaveBeenCalledTimes(4);
  });

  test.each(["disconnected", "sync", "close", "stop"])(
    "cancels pending data retry on %s",
    async (event) => {
      const { controller, control, createWebSocket } = startDataSession(1);
      if (event === "stop") await controller.stop();
      else if (event === "close") control.close();
      else
        control.message(JSON.stringify({ type: event, connectionId: "client", connectionIds: [] }));
      vi.advanceTimersByTime(5000);
      expect(
        createWebSocket.mock.calls.filter(([url]) => new URL(url).searchParams.has("connectionId")),
      ).toHaveLength(1);
    },
  );

  test("disconnect cancels only the matching client's retry", () => {
    const { control, createWebSocket } = startDataSession(2);
    control.message(JSON.stringify({ type: "connected", connectionId: "other" }));
    control.message(JSON.stringify({ type: "disconnected", connectionId: "client" }));
    vi.advanceTimersByTime(1000);
    expect(
      createWebSocket.mock.calls.map(([url]) => new URL(url).searchParams.get("connectionId")),
    ).toEqual([null, "client", "other", "other"]);
  });

  test("persistent data construction failures back off to one dial every 30 seconds", () => {
    const { control, createWebSocket } = startDataSession(Infinity);
    for (let attempt = 1; attempt <= 32; attempt++) {
      control.pong();
      vi.advanceTimersByTime(Math.min(attempt, 30) * 1000 - 1);
      expect(createWebSocket).toHaveBeenCalledTimes(attempt + 1);
      vi.advanceTimersByTime(1);
      expect(createWebSocket).toHaveBeenCalledTimes(attempt + 2);
    }
    expect(control.terminateCalls).toBe(0);
  });

  test("a healthy control channel needs no additional sync to retry a data socket", () => {
    const { control, createWebSocket } = startDataSession(1);
    for (let i = 0; i < 9; i++) {
      control.pong();
      vi.advanceTimersByTime(10000);
      if (relay.sockets[1]?.readyState === FakeRelayWebSocket.CONNECTING) relay.sockets[1].open();
    }
    expect(control.pingCalls).toBe(10);
    expect(createWebSocket).toHaveBeenCalledTimes(3);
  });

  test("duplicate sync and connected messages share the pending data retry", () => {
    const { control, sync, createWebSocket } = startDataSession(1);
    control.message(sync);
    control.message(JSON.stringify({ type: "connected", connectionId: "client" }));
    expect(createWebSocket).toHaveBeenCalledTimes(2);
    vi.advanceTimersByTime(1000);
    control.message(sync);
    expect(createWebSocket).toHaveBeenCalledTimes(3);
    expect(relay.sockets).toHaveLength(2);
  });

  test("a stale timer callback cannot remove the new control's retry for the same id", () => {
    const { control, sync, createWebSocket } = startDataSession(3);
    const timers = vi.spyOn(globalThis, "setTimeout");
    try {
      vi.advanceTimersByTime(1000);
      const stale = timers.mock.calls.find(([, delay]) => delay === 2000)?.[0];
      if (typeof stale !== "function") throw new Error("Missing second data retry");
      control.close();
      vi.advanceTimersByTime(1000);
      const replacement = relay.sockets[1];
      replacement.open();
      replacement.message(sync);
      expect(createWebSocket).toHaveBeenCalledTimes(5);
      // Inject a late callback even though the old timeout was cancelled.
      stale();
      expect(createWebSocket).toHaveBeenCalledTimes(5);
      vi.advanceTimersByTime(1000);
      expect(createWebSocket).toHaveBeenCalledTimes(6);
    } finally {
      timers.mockRestore();
    }
  });

  test("partial malformed sync cannot evict a working data socket", () => {
    const { control } = startDataSession(0);
    const live = relay.sockets[1];
    live.open();
    control.message(JSON.stringify({ type: "sync", connectionIds: [null] }));
    expect(live.readyState).toBe(FakeRelayWebSocket.OPEN);
    control.message(JSON.stringify({ type: "sync", connectionIds: [] }));
    expect(live.readyState).toBe(FakeRelayWebSocket.CLOSED);
  });

  test("an upgrade still in flight across control reconnect is reused and can retry if it fails", () => {
    const { control, sync, createWebSocket } = startDataSession(0);
    const connecting = relay.sockets[1];
    control.close();
    vi.advanceTimersByTime(1000);
    const replacement = relay.sockets[2];
    replacement.open();
    replacement.message(sync);
    expect(createWebSocket).toHaveBeenCalledTimes(3);
    connecting.terminate();
    vi.advanceTimersByTime(1000);
    expect(createWebSocket).toHaveBeenCalledTimes(4);
  });

  test("a retry due while control is closing waits for the next control sync", () => {
    const { control, createWebSocket, sync } = startDataSession(1);
    control.readyState = WebSocket.CLOSING;
    vi.advanceTimersByTime(1000);
    expect(createWebSocket).toHaveBeenCalledTimes(2);
    control.close();
    vi.advanceTimersByTime(1000);
    relay.sockets[1].open();
    control.message(sync);
    expect(createWebSocket).toHaveBeenCalledTimes(3);
    relay.sockets[1].message(sync);
    expect(createWebSocket).toHaveBeenCalledTimes(4);
  });

  test("a replacement control sync retains live data but removes orphaned upgrades", () => {
    const { control, attachSocket } = startDataSession(0);
    const live = relay.sockets[1];
    live.open();
    control.message(JSON.stringify({ type: "connected", connectionId: "gone" }));
    const orphan = relay.sockets[2];
    control.close();
    orphan.open();
    vi.advanceTimersByTime(1000);
    const replacement = relay.sockets[3];
    replacement.open();
    replacement.message(JSON.stringify({ type: "sync", connectionIds: ["client"] }));
    expect(live.readyState).toBe(FakeRelayWebSocket.OPEN);
    expect(orphan.readyState).toBe(FakeRelayWebSocket.CLOSED);
    expect(attachSocket).toHaveBeenCalledTimes(2);
    expect(relay.sockets).toHaveLength(4);
  });

  test("failed data upgrade retries with backoff even without another sync", () => {
    const { control, createWebSocket, attachSocket } = startDataSession(0);
    relay.sockets[1].terminate();
    vi.advanceTimersByTime(999);
    expect(createWebSocket).toHaveBeenCalledTimes(2);
    vi.advanceTimersByTime(1);
    expect(createWebSocket).toHaveBeenCalledTimes(3);
    relay.sockets[2].terminate();
    vi.advanceTimersByTime(1999);
    expect(createWebSocket).toHaveBeenCalledTimes(3);
    vi.advanceTimersByTime(1);
    relay.sockets[3].open();
    expect(attachSocket).toHaveBeenCalledTimes(1);
    relay.sockets[3].close(1012);
    control.pong();
    vi.advanceTimersByTime(30000);
    expect(createWebSocket).toHaveBeenCalledTimes(4);
    control.message(JSON.stringify({ type: "connected", connectionId: "client" }));
    expect(createWebSocket).toHaveBeenCalledTimes(5);
  });

  test("a new sync does not deduplicate against closing data or lose its replacement on late close", () => {
    const { control, sync, createWebSocket } = startDataSession(0);
    const old = relay.sockets[1];
    old.open();
    control.close();
    vi.advanceTimersByTime(1000);
    const replacement = relay.sockets[2];
    replacement.open();
    old.readyState = WebSocket.CLOSING;
    replacement.message(sync);
    expect(createWebSocket).toHaveBeenCalledTimes(4);
    old.close();
    replacement.message(sync);
    expect(createWebSocket).toHaveBeenCalledTimes(4);
  });

  test("withdrawn data upgrades cannot attach late or redial after disconnect", () => {
    const { control, attachSocket, createWebSocket } = startDataSession(0);
    const data = relay.sockets[1];
    control.message(JSON.stringify({ type: "disconnected", connectionId: "client" }));
    data.open();
    vi.advanceTimersByTime(3000);
    expect(attachSocket).not.toHaveBeenCalled();
    expect(createWebSocket).toHaveBeenCalledTimes(2);
  });

  test.each(["throw", "reject"])(
    "an escaping attach callback failure (%s) closes only its socket",
    async (kind) => {
      const { control, createWebSocket, logger } = startDataSession(0, () => {
        const error = new Error("fixture admission detail");
        if (kind === "throw") throw error;
        return Promise.reject(error);
      });
      const data = relay.sockets[1];
      const close = vi.spyOn(data, "close");
      data.open();
      await vi.advanceTimersByTimeAsync(0);
      expect(close).toHaveBeenCalledWith(1011, "Relay session admission failed");
      expect(hasLogMessage(logger, "warn", "relay_data_attach_failed")).toBe(true);
      expect(JSON.stringify(logger.messages)).not.toContain("fixture admission detail");
      vi.advanceTimersByTime(5000);
      expect(control.readyState).toBe(WebSocket.OPEN);
      expect(createWebSocket).toHaveBeenCalledTimes(2);
    },
  );

  test.each(["timeout", "malformed", "policy"])(
    "post-open E2EE %s waits for the relay before reusing the connection ID",
    async (kind) => {
      const admit = vi.fn(async () => {});
      const { control, createWebSocket, attachSocket } = startDataSession(0, (socket) =>
        admitSecuredRelaySocket(
          socket,
          {
            logger: pino({ level: "silent" }),
            daemonKeyPair: generateKeyPair(),
            requireProtectedMode: () => true,
          },
          admit,
        ),
      );
      const data = relay.sockets[1];
      const close = vi.spyOn(data, "close");
      data.open();
      if (kind === "malformed") data.message("invalid");
      if (kind === "policy") data.message(JSON.stringify({ type: "e2ee_hello", key: "legacy" }));
      if (kind === "timeout") await vi.advanceTimersByTimeAsync(15000);
      await attachSocket.mock.results[0].value;
      expect(admit).not.toHaveBeenCalled();
      if (kind === "timeout") expect(data.terminateCalls).toBe(1);
      else expect(close.mock.calls[0][0]).toBe(kind === "policy" ? 1008 : 1011);
      expect(data.readyState).toBe(WebSocket.CLOSED);
      control.pong();
      vi.advanceTimersByTime(30000);
      expect(createWebSocket).toHaveBeenCalledTimes(2);
      control.message(JSON.stringify({ type: "connected", connectionId: "client" }));
      expect(createWebSocket).toHaveBeenCalledTimes(3);
    },
  );

  test.each([
    "reject",
    "stop during ready",
    "stop during admission",
    "disconnect during admission",
  ])("protected relay admission: %s", async (scenario) => {
    const daemonKeyPair = generateKeyPair();
    const securityLogger = createMockLogger();
    const received: unknown[] = [];
    let attachments = 0;
    let release!: () => void;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    async function attach({ socket: secured }: SecuredRelaySocket) {
      attachments++;
      if (scenario === "reject") throw new Error("synthetic admission failure");
      secured.on("message", (data) => received.push(data));
      await gate;
    }
    const { controller, control, attachSocket, createWebSocket, logger } = startDataSession(
      0,
      (socket) =>
        admitSecuredRelaySocket(
          socket,
          {
            daemonKeyPair,
            logger: securityLogger as unknown as pino.Logger,
            requireProtectedMode: () => true,
          },
          attach,
        ),
    );
    const data = relay.sockets[1];
    const close = vi.spyOn(data, "close");
    if (scenario === "stop during ready") {
      // Real ws enters CLOSING before the close event reaches the channel.
      close.mockImplementation(() => {
        data.readyState = WebSocket.CLOSING;
      });
      data.deferSendCompletion = true;
    }
    data.open();
    const clientTransport: Transport = {
      send: (frame) => data.message(frame),
      close: () => {},
      onmessage: null,
      onclose: null,
      onerror: null,
    };
    data.onSend = (frame) =>
      clientTransport.onmessage?.({
        data: frame instanceof Uint8Array ? frame.slice().buffer : frame,
        isBinary: typeof frame !== "string",
      });
    const client = await openClientSecureChannel(clientTransport, {
      daemonPublicKeyB64: exportPublicKey(daemonKeyPair.publicKey),
    });
    await vi.advanceTimersByTimeAsync(0);
    if (scenario === "stop during ready") {
      await controller.stop();
      data.completeNextSend();
    } else if (scenario !== "reject") {
      expect(attachments).toBe(1);
      await client.send("early");
      if (scenario === "stop during admission") await controller.stop();
      else control.message(JSON.stringify({ type: "disconnected", connectionId: "client" }));
    }
    release();
    await attachSocket.mock.results[0].value;
    await vi.advanceTimersByTimeAsync(16_000);
    expect(attachments).toBe(scenario === "stop during ready" ? 0 : 1);
    expect(received).toEqual([]);
    expect(close).toHaveBeenCalledTimes(1);
    if (scenario === "reject") {
      expect(close).toHaveBeenCalledWith(1011, "Relay session admission failed");
    }
    expect(hasLogMessage(securityLogger, "warn", "relay_session_admission_failed")).toBe(
      scenario === "reject",
    );
    expect(hasLogMessage(logger, "warn", "relay_data_attach_failed")).toBe(false);
    expect(data.terminateCalls).toBe(0);
    expect(createWebSocket).toHaveBeenCalledTimes(2);
  });

  test("the data open timeout retries once and is cancelled after open", () => {
    const { createWebSocket } = startDataSession(0);
    const data = relay.sockets[1];
    vi.advanceTimersByTime(14999);
    expect(data.terminateCalls).toBe(0);
    vi.advanceTimersByTime(1);
    expect(data.terminateCalls).toBe(1);
    vi.advanceTimersByTime(999);
    expect(createWebSocket).toHaveBeenCalledTimes(2);
    vi.advanceTimersByTime(1);
    expect(createWebSocket).toHaveBeenCalledTimes(3);
    const replacement = relay.sockets[2];
    replacement.open();
    vi.advanceTimersByTime(15000);
    expect(replacement.terminateCalls).toBe(0);
  });

  test.each([
    { opened: false, listed: true },
    { opened: false, listed: false },
    { opened: true, listed: true },
    { opened: true, listed: false },
  ])(
    "data close in the control gap waits for authoritative sync (opened=$opened, listed=$listed)",
    ({ opened, listed }) => {
      const { control, createWebSocket, sync } = startDataSession(0);
      const data = relay.sockets[1];
      if (opened) data.open();
      control.close();
      if (opened) data.close(1012);
      else data.terminate();
      vi.advanceTimersByTime(1000);
      const next = relay.sockets[2];
      next.open();
      control.message(sync);
      next.pong();
      vi.advanceTimersByTime(2500);
      expect(createWebSocket).toHaveBeenCalledTimes(3);
      next.message(listed ? sync : JSON.stringify({ type: "sync", connectionIds: [] }));
      expect(createWebSocket).toHaveBeenCalledTimes(listed ? 4 : 3);
    },
  );

  test("late attach rejection cannot close or redial a replacement socket", async () => {
    let fail!: () => void;
    const pending = new Promise<void>((_, reject) => {
      fail = () => reject(new Error("late failure"));
    });
    const { control, createWebSocket } = startDataSession(0, () => pending);
    const first = relay.sockets[1];
    first.open();
    control.message(JSON.stringify({ type: "disconnected", connectionId: "client" }));
    control.message(JSON.stringify({ type: "connected", connectionId: "client" }));
    const replacement = relay.sockets[2];
    fail();
    await vi.advanceTimersByTimeAsync(2000);
    expect(replacement.readyState).toBe(WebSocket.CONNECTING);
    expect(createWebSocket).toHaveBeenCalledTimes(3);
  });

  test("logs relay_control_connected only after first valid control message", () => {
    const logger = createMockLogger();
    const controller = startRelayTransport({
      logger: logger as unknown as pino.Logger,
      attachSocket: async () => {},
      relayEndpoint: "relay.paseo.sh:443",
      relayUseTls: true,
      serverId: "srv_test",
      createWebSocket: relay.createWebSocket,
    });
    controllers.push(controller);

    const control = relay.sockets[0];
    expect(control).toBeDefined();

    control.open();
    expect(hasLogMessage(logger, "info", "relay_control_connected")).toBe(false);
    expect(control.pingCalls).toBeGreaterThan(0);

    control.message(JSON.stringify({ type: "sync", connectionIds: [] }));
    expect(hasLogMessage(logger, "info", "relay_control_connected")).toBe(true);
  });

  test("terminates and reconnects when control socket opens but never becomes ready", () => {
    vi.useFakeTimers();
    const logger = createMockLogger();
    const controller = startRelayTransport({
      logger: logger as unknown as pino.Logger,
      attachSocket: async () => {},
      relayEndpoint: "relay.paseo.sh:443",
      relayUseTls: true,
      serverId: "srv_test",
      createWebSocket: relay.createWebSocket,
    });
    controllers.push(controller);

    const firstControl = relay.sockets[0];
    firstControl.open();

    vi.advanceTimersByTime(8_000);
    expect(hasLogMessage(logger, "warn", "relay_control_ready_timeout_terminating")).toBe(true);
    expect(firstControl.terminateCalls).toBe(1);

    vi.advanceTimersByTime(1_000);
    expect(relay.sockets.length).toBeGreaterThanOrEqual(2);
  });

  test("terminates stale control sockets in under one minute", () => {
    vi.useFakeTimers();
    const logger = createMockLogger();
    const controller = startRelayTransport({
      logger: logger as unknown as pino.Logger,
      attachSocket: async () => {},
      relayEndpoint: "relay.paseo.sh:443",
      relayUseTls: true,
      serverId: "srv_test",
      createWebSocket: relay.createWebSocket,
    });
    controllers.push(controller);

    const control = relay.sockets[0];
    control.open();
    control.message(JSON.stringify({ type: "sync", connectionIds: [] }));
    logger.messages.length = 0;

    vi.advanceTimersByTime(40_000);
    expect(hasLogMessage(logger, "warn", "relay_control_stale_terminating")).toBe(true);
    expect(control.terminateCalls).toBe(1);
  });

  test("passes stable relay external session metadata when attaching data socket", async () => {
    const logger = createMockLogger();
    const attachedSockets: unknown[] = [];
    const attachedMetadata: unknown[] = [];
    const attachSocket = async (socket: unknown, metadata: unknown) => {
      attachedSockets.push(socket);
      attachedMetadata.push(metadata);
    };
    const controller = startRelayTransport({
      logger: logger as unknown as pino.Logger,
      attachSocket,
      relayEndpoint: "relay.paseo.sh:443",
      relayUseTls: true,
      serverId: "srv_test",
      createWebSocket: relay.createWebSocket,
    });
    controllers.push(controller);

    const control = relay.sockets[0];
    control.open();
    control.message(JSON.stringify({ type: "sync", connectionIds: [] }));
    control.message(JSON.stringify({ type: "connected", connectionId: "clt_test" }));

    const dataSocket = relay.sockets[1];
    expect(dataSocket).toBeDefined();
    dataSocket.open();

    await Promise.resolve();

    expect(attachedSockets).toEqual([dataSocket]);
    expect(attachedMetadata).toEqual([
      {
        transport: "relay",
        externalSessionKey: "session:clt_test",
        relayConnectionId: "clt_test",
      },
    ]);
  });

  test("uses relayUseTls for control and data socket URLs", () => {
    const logger = createMockLogger();
    const controller = startRelayTransport({
      logger: logger as unknown as pino.Logger,
      attachSocket: async () => {},
      relayEndpoint: "[::1]:443",
      relayUseTls: true,
      serverId: "srv_test",
      createWebSocket: relay.createWebSocket,
    });
    controllers.push(controller);

    const control = relay.sockets[0];
    control.open();
    control.message(JSON.stringify({ type: "sync", connectionIds: [] }));
    control.message(JSON.stringify({ type: "connected", connectionId: "clt_test" }));

    expect(relay.sockets[0]?.url).toMatch(/^wss:\/\/\[::1\]\/ws\?/);
    expect(relay.sockets[1]?.url).toMatch(/^wss:\/\/\[::1\]\/ws\?/);
  });
});

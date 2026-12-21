import { fork } from "node:child_process";
import dns from "node:dns";
import pino from "pino";
import { createTestPaseoDaemon } from "../test-utils/paseo-daemon.js";
import { DaemonClient } from "../test-utils/daemon-client.js";
import { mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { createServer, type Server } from "node:http";
import { once } from "node:events";
import { connect } from "node:net";
import { afterEach, expect, test, vi } from "vitest";
import { WebSocket, WebSocketServer } from "ws";
import { getGlobalDispatcher, setGlobalDispatcher } from "undici";
import { parseProxyConfig, readProxyConfig } from "./proxy-config.js";
import {
  initializeApplicationProxy,
  proxyOverrides,
  initializeEnvironmentProxy,
  webSocketProxyAgent,
} from "./index.js";
import { ConnectedHosts } from "../connected-hosts/index.js";
const original = getGlobalDispatcher();
const servers: Server[] = [];
afterEach(async () => {
  const installed = getGlobalDispatcher();
  setGlobalDispatcher(original);
  if (installed !== original) await installed.close();
  await Promise.all(
    servers.splice(0).map(
      (server) =>
        new Promise<void>((resolve) => {
          server.closeAllConnections();
          server.close(() => resolve());
        }),
    ),
  );
});
async function listen(server: Server) {
  servers.push(server);
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  const address = server.address();
  if (!address || typeof address === "string") throw new Error("Missing address");
  return `127.0.0.1:${address.port}`;
}
async function proxy() {
  const tunnels: string[] = [];
  const server = createServer();
  server.on("connect", (request, socket) => {
    tunnels.push(request.url!);
    socket.end("HTTP/1.1 502 Bad Gateway\r\nConnection: close\r\n\r\n");
  });
  return { url: `http://${await listen(server)}`, tunnels };
}
test("loopback fetch and WebSockets bypass HTTP_PROXY with empty NO_PROXY", async () => {
  const recorder = await proxy();
  initializeEnvironmentProxy({ HTTP_PROXY: recorder.url, NO_PROXY: "" });
  const server = createServer((_, response) => response.end("direct"));
  const sockets = new WebSocketServer({ server });
  sockets.on("connection", (socket) => socket.send("direct"));
  const address = await listen(server);
  expect(await (await fetch(`http://${address}`)).text()).toBe("direct");
  const socket = new WebSocket(`ws://${address}`, {
    agent: webSocketProxyAgent(`ws://${address}`),
  });
  expect((await once(socket, "message"))[0].toString()).toBe("direct");
  socket.close();
  await once(socket, "close");
  await new Promise<void>((resolve) => sockets.close(() => resolve()));
  for (const host of ["localhost", "127.0.0.1", "[::1]"])
    expect(webSocketProxyAgent(`wss://${host}:1234`)).toBeUndefined();
  expect(recorder.tunnels).toEqual([]);
});
test("fetch and WebSockets send non-loopback traffic through CONNECT", async () => {
  const recorder = await proxy();
  initializeEnvironmentProxy({ http_proxy: recorder.url });
  await expect(
    fetch("https://vendor.invalid/", { signal: AbortSignal.timeout(500) }),
  ).rejects.toThrow();
  const socket = new WebSocket("wss://vendor.invalid", {
    agent: webSocketProxyAgent("wss://vendor.invalid"),
  });
  await once(socket, "error");
  expect(
    recorder.tunnels.filter((host) => host === "vendor.invalid:443").length,
  ).toBeGreaterThanOrEqual(2);
});
test("NO_PROXY and absent variables keep matching WebSockets direct", async () => {
  const recorder = await proxy();
  initializeEnvironmentProxy({
    HTTPS_PROXY: recorder.url,
    NO_PROXY: "vendor.invalid,.example.invalid:443",
  });
  expect(webSocketProxyAgent("wss://vendor.invalid")).toBeUndefined();
  await expect(
    fetch("https://vendor.invalid/", { signal: AbortSignal.timeout(500) }),
  ).rejects.toThrow();
  expect(webSocketProxyAgent("wss://sub.example.invalid")).toBeUndefined();
  expect(webSocketProxyAgent("wss://example.invalid:444")).toBeDefined();
  initializeEnvironmentProxy({ HTTP_PROXY: recorder.url, no_proxy: "*" });
  expect(webSocketProxyAgent("ws://vendor.invalid")).toBeUndefined();
  initializeEnvironmentProxy({});
  expect(webSocketProxyAgent("wss://vendor.invalid")).toBeUndefined();
  const address = await listen(createServer((_, response) => response.end("direct")));
  expect(await (await fetch(`http://${address}`)).text()).toBe("direct");
  expect(recorder.tunnels).toEqual([]);
});

test.each(["127.0.0.1", "localhost"])(
  "scheme-less %s proxies work for fetch and WebSockets",
  async (host) => {
    const recorder = await proxy();
    const address = new URL(recorder.url);
    initializeEnvironmentProxy({ https_proxy: `${host}:${address.port}` });
    await expect(
      fetch("https://vendor.invalid", { signal: AbortSignal.timeout(500) }),
    ).rejects.toThrow();
    const socket = new WebSocket("wss://vendor.invalid", {
      agent: webSocketProxyAgent("wss://vendor.invalid"),
    });
    await once(socket, "error");
    expect(recorder.tunnels).toContain("vendor.invalid:443");
  },
);

test.each([
  "http://[",
  "http://user%zz:secret@proxy.corp",
  "socks5://127.0.0.1:7890",
  "ftp://proxy.corp:8080",
])("ignores invalid or unsupported proxy %s without stopping startup", async (value) => {
  const recorder = await proxy();
  expect(initializeEnvironmentProxy({ HTTP_PROXY: recorder.url, https_proxy: value })).toEqual([
    "https_proxy",
  ]);
  expect(webSocketProxyAgent("wss://vendor.invalid")).toBeDefined();
  await expect(
    fetch("https://vendor.invalid", { signal: AbortSignal.timeout(500) }),
  ).rejects.toThrow();
  const socket = new WebSocket("wss://vendor.invalid", {
    agent: webSocketProxyAgent("wss://vendor.invalid"),
  });
  await once(socket, "error");
  expect(recorder.tunnels).toEqual(["vendor.invalid:443", "vendor.invalid:443"]);
});

test("daemon starts with an ignored proxy and writes one redacted warning to daemon.log", async () => {
  const home = await mkdtemp(path.join(os.tmpdir(), "daemon-invalid-proxy-"));
  const env = Object.fromEntries(
    Object.entries(process.env).filter(
      ([key]) => !["http_proxy", "https_proxy"].includes(key.toLowerCase()),
    ),
  );
  const worker = fork(fileURLToPath(new URL("../daemon-worker.ts", import.meta.url)), [], {
    execArgv: ["--import", "tsx"],
    silent: true,
    env: {
      ...env,
      PASEO_HOME: home,
      HOME: home,
      USERPROFILE: home,
      PASEO_LISTEN: "127.0.0.1:0",
      PASEO_RELAY_ENABLED: "0",
      https_proxy: "socks5://private:secret@127.0.0.1:7890",
    },
  });
  worker.stdout?.resume();
  let stderr = "";
  worker.stderr?.on("data", (chunk) => {
    stderr += String(chunk);
  });
  try {
    await new Promise<void>((resolve, reject) => {
      worker.on("message", (message) => {
        if (
          typeof message === "object" &&
          message !== null &&
          "type" in message &&
          message.type === "paseo:ready"
        )
          resolve();
      });
      worker.on("exit", (code) => reject(new Error(`Worker exited ${code}: ${stderr}`)));
    });
    const log = await readFile(path.join(home, "daemon.log"), "utf8");
    const warnings = log
      .split("\n")
      .filter((line) => line.includes("Ignoring invalid or unsupported HTTP proxy variable"));
    expect(warnings).toHaveLength(1);
    expect(JSON.parse(warnings[0]!).variable).toBe("https_proxy");
    expect(warnings[0]).not.toContain("secret");
  } finally {
    if (worker.exitCode === null && worker.signalCode === null) {
      const exited = once(worker, "exit");
      worker.kill("SIGTERM");
      await exited;
    }
    await rm(home, { recursive: true, force: true });
  }
}, 60_000);

test("accepts a scheme-less corporate proxy hostname", () => {
  expect(initializeEnvironmentProxy({ https_proxy: "proxy.corp:8080" })).toEqual([]);
  expect(webSocketProxyAgent("wss://vendor.invalid")).toBeDefined();
});

test("an ignored lowercase variable falls back to the uppercase variable", async () => {
  const recorder = await proxy();
  expect(
    initializeEnvironmentProxy(
      {
        https_proxy: "socks5://proxy.invalid",
        HTTPS_PROXY: recorder.url,
      },
      "linux",
    ),
  ).toEqual(["https_proxy"]);
  await expect(
    fetch("https://vendor.invalid", { signal: AbortSignal.timeout(500) }),
  ).rejects.toThrow();
  const socket = new WebSocket("wss://vendor.invalid", {
    agent: webSocketProxyAgent("wss://vendor.invalid"),
  });
  await once(socket, "error");
  expect(recorder.tunnels).toEqual(["vendor.invalid:443", "vendor.invalid:443"]);
});

test("case-insensitive environment access reports a variable only once", () => {
  const env = new Proxy(
    { https_proxy: "socks5://127.0.0.1:7890" },
    {
      get(target, key) {
        return Reflect.get(target, typeof key === "string" ? key.toLowerCase() : key);
      },
    },
  );
  expect(initializeEnvironmentProxy(env)).toEqual(["https_proxy"]);
});

test("connected-host links send remote WebSockets through the environment proxy", async () => {
  const recorder = await proxy();
  initializeEnvironmentProxy({ HTTPS_PROXY: recorder.url });
  const home = await mkdtemp(path.join(os.tmpdir(), "connected-host-proxy-"));
  const hosts = new ConnectedHosts(home, { serverId: "self", label: "Self" });
  try {
    await hosts.add(
      { connection: "wss://remote.invalid/ws" },
      { sourceId: "test", manageSources: true },
    );
    await expect.poll(() => recorder.tunnels).toContain("remote.invalid:443");
  } finally {
    await hosts.close();
    await rm(home, { recursive: true, force: true });
  }
});

test.each(["corp.internal,*", "vendor.invalid:0443"])(
  "fetch and WebSockets share NO_PROXY=%s",
  async (noProxy) => {
    const recorder = await proxy();
    initializeEnvironmentProxy({ HTTPS_PROXY: recorder.url, NO_PROXY: noProxy });
    expect(webSocketProxyAgent("wss://vendor.invalid")).toBeUndefined();
    await expect(
      fetch("https://vendor.invalid", { signal: AbortSignal.timeout(500) }),
    ).rejects.toThrow();
    expect(recorder.tunnels).toEqual([]);
  },
);

test("Windows mixed-case environment names route and bypass both transports", async () => {
  const recorder = await proxy();
  // Windows preserves spelling but treats environment names without regard to case.
  initializeEnvironmentProxy({ Https_Proxy: recorder.url, No_Proxy: "other.invalid" }, "win32");
  expect(webSocketProxyAgent("wss://other.invalid")).toBeUndefined();
  await expect(
    fetch("https://other.invalid", { signal: AbortSignal.timeout(500) }),
  ).rejects.toThrow();
  expect(webSocketProxyAgent("wss://vendor.invalid")).toBeDefined();
  await expect(
    fetch("https://vendor.invalid", { signal: AbortSignal.timeout(500) }),
  ).rejects.toThrow();
  const socket = new WebSocket("wss://vendor.invalid", {
    agent: webSocketProxyAgent("wss://vendor.invalid"),
  });
  await once(socket, "error");
  expect(recorder.tunnels).toEqual(["vendor.invalid:443", "vendor.invalid:443"]);
});

test("POSIX mixed-case names do not override standard proxy names", async () => {
  const recorder = await proxy();
  initializeEnvironmentProxy(
    { Https_Proxy: recorder.url, HTTPS_PROXY: recorder.url, No_Proxy: "*" },
    "linux",
  );
  expect(webSocketProxyAgent("wss://vendor.invalid")).toBeDefined();
  await expect(
    fetch("https://vendor.invalid", { signal: AbortSignal.timeout(500) }),
  ).rejects.toThrow();
  expect(recorder.tunnels).toEqual(["vendor.invalid:443"]);
});

test("proxy credentials stay on CONNECT and do not reach the HTTP origin", async () => {
  let originAuthorization: string | undefined;
  const origin = createServer((request, response) => {
    originAuthorization = request.headers["proxy-authorization"];
    response.end("through proxy");
  });
  const originAddress = new URL(`http://${await listen(origin)}`);
  const authorizations: (string | undefined)[] = [];
  const server = createServer();
  server.on("connect", (request, socket, head) => {
    authorizations.push(request.headers["proxy-authorization"]);
    const upstream = connect(Number(originAddress.port), "127.0.0.1", () => {
      socket.write("HTTP/1.1 200 Connection Established\r\n\r\n");
      if (head.length) upstream.write(head);
      socket.pipe(upstream).pipe(socket);
    });
    socket.on("error", () => upstream.destroy());
    upstream.on("error", () => socket.destroy());
    socket.on("close", () => upstream.destroy());
  });
  initializeEnvironmentProxy({ HTTP_PROXY: `http://user:@${await listen(server)}` });
  const response = await fetch("http://vendor.invalid", { signal: AbortSignal.timeout(3000) });
  expect(await response.text()).toBe("through proxy");
  expect(authorizations).toEqual([`Basic ${Buffer.from("user:").toString("base64")}`]);
  expect(originAuthorization).toBeUndefined();
});

test.each(["user:@", ":secret@", "user:secret@"])(
  "fetch and WebSockets authenticate proxy credentials %s",
  async (credentials) => {
    const authorizations: (string | undefined)[] = [];
    const server = createServer();
    server.on("connect", (request, socket) => {
      authorizations.push(request.headers["proxy-authorization"]);
      socket.end("HTTP/1.1 502 Bad Gateway\r\nConnection: close\r\n\r\n");
    });
    initializeEnvironmentProxy({ HTTPS_PROXY: `http://${credentials}${await listen(server)}` });
    await expect(
      fetch("https://vendor.invalid", { signal: AbortSignal.timeout(500) }),
    ).rejects.toThrow();
    const socket = new WebSocket("wss://vendor.invalid", {
      agent: webSocketProxyAgent("wss://vendor.invalid"),
    });
    await once(socket, "error");
    const expected = `Basic ${Buffer.from(credentials.slice(0, -1)).toString("base64")}`;
    expect(authorizations).toEqual([expected, expected]);
  },
);

test("managed macOS honors system DIRECT, protocol switches and exceptions over inherited proxies", async () => {
  const recorder = await proxy();
  const env = {
    PASEO_DESKTOP_MANAGED: "1",
    HTTPS_PROXY: recorder.url,
    ALL_PROXY: recorder.url,
    NO_PROXY: "*",
  };
  const snapshot = (body: string) => () => "<dictionary> {\n" + body + "\n}";
  await initializeApplicationProxy(env, "darwin", { mode: "system" }, snapshot(""));
  expect(webSocketProxyAgent("wss://vendor.invalid")).toBeUndefined();
  expect(proxyOverrides("https://vendor.invalid")).toMatchObject({
    HTTPS_PROXY: "",
    ALL_PROXY: "",
    NO_PROXY: "*",
  });
  await initializeApplicationProxy(
    env,
    "darwin",
    { mode: "system" },
    snapshot(`
HTTPEnable : 1
HTTPProxy : 127.0.0.1
HTTPPort : ${new URL(recorder.url).port}
ExcludeSimpleHostnames : 1
ExceptionsList : <array> {
  0 : *.corp.invalid
  1 : 10.0.0.0/8
  2 : 169.254/16
}
`),
  );
  for (const host of [
    "localhost",
    "127.0.0.2",
    "[::1]",
    "intranet",
    "a.corp.invalid",
    "10.1.2.3",
    "169.254.1.2",
  ])
    expect(webSocketProxyAgent("ws://" + host)).toBeUndefined();
  expect(webSocketProxyAgent("wss://vendor.invalid")).toBeUndefined();
  expect(webSocketProxyAgent("ws://vendor.invalid")).toBeDefined();
  await expect(
    fetch("http://vendor.invalid", { signal: AbortSignal.timeout(1000) }),
  ).rejects.toThrow();
  expect(recorder.tunnels).toContain("vendor.invalid:80");
});

test("manual and direct modes skip system lookup and invalid settings stay redacted", async () => {
  const forbidden = (): never => {
    throw new Error("secret");
  };
  const manual = parseProxyConfig({
    mode: "manual",
    url: "http://proxy.invalid:8080",
    bypass: ["*.corp.invalid"],
  });
  await initializeApplicationProxy({}, "darwin", manual, forbidden);
  expect(proxyOverrides("https://vendor.invalid")?.https_proxy).toBe("http://proxy.invalid:8080");
  expect(proxyOverrides("https://a.corp.invalid")?.no_proxy?.split(",")).toContain(
    "a.corp.invalid",
  );
  await initializeApplicationProxy({}, "darwin", { mode: "direct" }, forbidden);
  expect(webSocketProxyAgent("wss://vendor.invalid")).toBeUndefined();
  for (const value of [
    { mode: "manual", url: "http://user:secret@proxy.invalid" },
    { mode: "secret" },
  ])
    expect(() => parseProxyConfig(value)).toThrow(/^Invalid proxy.json$/);
});

test("only managed macOS defaults to system and explicit settings win", async () => {
  const home = await mkdtemp(path.join(os.tmpdir(), "proxy-config-"));
  const env = { PASEO_HOME: home };
  try {
    expect((await readProxyConfig(env, "darwin", true)).mode).toBe("system");
    expect((await readProxyConfig(env, "darwin", false)).mode).toBe("environment");
    await writeFile(path.join(home, "proxy.json"), '{"mode":"direct"}');
    expect((await readProxyConfig(env, "darwin", true)).mode).toBe("direct");
    expect((await readProxyConfig(env, "linux", true)).mode).toBe("environment");
    await writeFile(path.join(home, "proxy.json"), "secret");
    await expect(readProxyConfig(env, "darwin", true)).rejects.toThrow(
      /^Cannot read or validate proxy.json$/,
    );
  } finally {
    await rm(home, { recursive: true, force: true });
  }
});

test("unsupported or unreadable system settings never fall through to environment", async () => {
  for (const snapshot of [
    () => {
      throw new Error("secret");
    },
    () => "secret",
    () => "<dictionary> {\nProxyAutoConfigEnable : 1\n}",
    () => "<dictionary> {\nHTTPEnable : 1\nHTTPProxy : user:secret@host\nHTTPPort : 80\n}",
  ]) {
    await expect(
      initializeApplicationProxy({}, "darwin", { mode: "system" }, snapshot),
    ).rejects.toThrow(/^Cannot resolve macOS HTTP proxies .*proxy.json\.$/);
  }
});

test("HTTPS-only system proxy applies to Grok and WSS, leaving HTTP direct", async () => {
  await initializeApplicationProxy(
    {},
    "darwin",
    { mode: "system" },
    () => `<dictionary> {
    HTTPSEnable : 1
    HTTPSProxy : corp.invalid
    HTTPSPort : 8888
  }`,
  );
  expect(proxyOverrides("https://cli-chat-proxy.grok.com")).toMatchObject({
    HTTPS_PROXY: "http://corp.invalid:8888",
    https_proxy: "http://corp.invalid:8888",
    all_proxy: "",
  });
  expect(webSocketProxyAgent("wss://vendor.invalid")).toBeDefined();
  expect(webSocketProxyAgent("ws://vendor.invalid")).toBeUndefined();
});

function systemProxy(body: string) {
  return initializeApplicationProxy(
    {},
    "darwin",
    { mode: "system" },
    () => `<dictionary> {
${body}
}`,
  );
}

const httpSettings = `  HTTPEnable : 1
  HTTPProxy : first.invalid
  HTTPPort : 8080`;

test("scoped dictionaries cannot overwrite global proxies or merge ExceptionsList", async () => {
  const nested = `  __SCOPED__ : <dictionary> {
    en0 : <dictionary> {
      HTTPEnable : 0
      ExceptionsList : <array> {
        0 : scoped.invalid
      }
    }
    utun1 : <dictionary> {
      HTTPEnable : 1
      HTTPProxy : second.invalid
      HTTPPort : 9999
    }
  }`;
  await systemProxy(`${httpSettings}
  ExceptionsList : <array> {
    0 : global.invalid
  }
${nested}`);
  expect(webSocketProxyAgent("ws://global.invalid")).toBeUndefined();
  expect(webSocketProxyAgent("ws://scoped.invalid")).toBeDefined();
  expect(proxyOverrides("http://vendor.invalid")?.HTTP_PROXY).toBe("http://first.invalid:8080");
  await systemProxy(nested);
  expect(webSocketProxyAgent("ws://vendor.invalid")).toBeUndefined();
});

test("HTTP takes precedence over SOCKS without silently using DIRECT for HTTPS", async () => {
  await systemProxy(`${httpSettings}
  SOCKSEnable : 1
  SOCKSProxy : socks.invalid
  SOCKSPort : 1080`);
  expect(webSocketProxyAgent("ws://vendor.invalid")).toBeDefined();
  expect(webSocketProxyAgent("wss://localhost")).toBeUndefined();
  expect(() => webSocketProxyAgent("wss://vendor.invalid")).toThrow(/SOCKS/);
  await systemProxy(`${httpSettings}
  HTTPSEnable : 1
  HTTPSProxy : secure.invalid
  HTTPSPort : 8443
  SOCKSEnable : 1`);
  expect(webSocketProxyAgent("wss://vendor.invalid")).toBeDefined();
});

test("mixed IPv4 and IPv6 CIDRs respect prefix boundaries and address families", async () => {
  await systemProxy(`${httpSettings}
  ExceptionsList : <array> {
    0 : 192.0.2.128/25
    1 : 2001:db8:abcd::/48
  }`);
  for (const host of [
    "192.0.2.128",
    "192.0.2.255",
    "[2001:db8:abcd::1]",
    "[2001:db8:abcd:ffff::1]",
  ])
    expect(webSocketProxyAgent("ws://" + host)).toBeUndefined();
  for (const host of ["192.0.2.127", "[2001:db8:abce::1]", "host.invalid"])
    expect(webSocketProxyAgent("ws://" + host)).toBeDefined();
});

test("a Grok billing exception does not force other CLI hosts direct or merge proxy protocols", async () => {
  await systemProxy(`${httpSettings}
  HTTPSEnable : 1
  HTTPSProxy : secure.invalid
  HTTPSPort : 8443
  ExceptionsList : <array> {
    0 : cli-chat-proxy.grok.com
    1 : *.internal.invalid
  }`);
  const env = proxyOverrides("https://cli-chat-proxy.grok.com");
  expect(env?.HTTP_PROXY).toBe("http://first.invalid:8080");
  expect(env?.HTTPS_PROXY).toBe("http://secure.invalid:8443");
  expect(env?.NO_PROXY?.split(",")).toContain("cli-chat-proxy.grok.com");
  expect(env?.NO_PROXY?.split(",")).toContain(".internal.invalid");
  expect(env?.NO_PROXY).not.toBe("*");
});

async function writeTestRelationship(
  home: string,
  hub: "local" | "none" | "revoked" | "active" | "pending",
  hubEndpoint: string,
  secure: boolean,
) {
  if (hub !== "none") {
    const record = {
      version: 2,
      state: hub === "local" ? "active" : hub,
      relationship: {
        daemonId: "test",
        idempotencyKey: "fixture",
        hubOrigin: (secure ? "https://" : "http://") + hubEndpoint,
        permissions: [],
        createdAt: "2026-01-01T00:00:00Z",
      },
      credential: { secret: "fixture" },
      ...(hub === "pending"
        ? {
            identity: { serverId: "test", daemonKeyFingerprint: "fixture" },
            enrollment: { token: "fixture" },
          }
        : {
            transport: {
              kind: "direct_websocket",
              webSocketUrl: (secure ? "wss://" : "ws://") + hubEndpoint + "/hub",
            },
          }),
    };
    await writeFile(path.join(home, "hub-relationship.json"), JSON.stringify(record), {
      mode: 0o600,
    });
  }
}

async function configureTestProxy(mode: "socks" | "mixed" | "bypass", proxyUrl: string) {
  const extra = {
    socks: "",
    mixed: `HTTPSEnable : 1
HTTPSProxy : 127.0.0.1
HTTPSPort : ${new URL(proxyUrl).port}`,
    bypass: `ExceptionsList : <array> {
  0 : relay.invalid
  1 : hub.invalid
}`,
  };
  await systemProxy(`SOCKSEnable : 1
SOCKSProxy : 127.0.0.1
SOCKSPort : 1080
${extra[mode]}`);
}

test.each([
  ["wss", "active", "socks"],
  ["wss", "none", "socks"],
  ["off", "active", "socks"],
  ["local", "active", "socks"],
  ["off", "none", "socks"],
  ["off", "revoked", "socks"],
  ["off", "pending", "socks"],
  ["local", "local", "socks"],
  ["ws", "active", "bypass"],
  ["wss", "active", "mixed"],
  ["ws", "none", "socks"],
] as const)(
  "daemon startup: relay=%s hub=%s proxy=%s",
  async (relay, hub, mode) => {
    const root = await mkdtemp(path.join(os.tmpdir(), "daemon-proxy-"));
    const home = path.join(root, ".paseo");
    await mkdir(home);
    const server = createServer();
    const local = await listen(server);
    const port = new URL("http://" + local).port;
    const ws = new WebSocketServer({ server });
    const accepted: string[] = [];
    ws.on("connection", (socket, req) => {
      if (req.url === "/hub") accepted.push("hub");
      else {
        accepted.push("relay");
        socket.send(JSON.stringify({ type: "sync", connectionIds: [] }));
      }
    });
    const relayEndpoint = relay === "local" ? local : "relay.invalid:" + port;
    const hubEndpoint = hub === "local" ? local : "hub.invalid:" + port;
    await writeTestRelationship(home, hub, hubEndpoint, hub !== "local" && mode !== "bypass");
    const recorder = await proxy();
    await configureTestProxy(mode, recorder.url);
    // Route even a regressed direct dial to the local fixture. Any such lookup
    // outside the explicit bypass case must fail the test.
    const lookup = dns.lookup;
    const dnsSpy = vi
      .spyOn(dns, "lookup")
      .mockImplementation((_host, ...args) => Reflect.apply(lookup, dns, ["127.0.0.1", ...args]));
    const logs: string[] = [];
    const hubWarnings: string[] = [];
    const logger = pino(
      { level: "warn" },
      {
        write(line) {
          if (line.includes("relay_control_connect_failed")) logs.push(line);
          if (line.includes("hub_socket_connect_failed")) hubWarnings.push(line);
        },
      },
    );
    let daemon: Awaited<ReturnType<typeof createTestPaseoDaemon>> | undefined;
    let client: DaemonClient | undefined;
    try {
      daemon = await createTestPaseoDaemon({
        logger,
        paseoHomeRoot: root,
        desktopManaged: true,
        mcpEnabled: false,
        pluginsEnabled: false,
        relayEnabled: relay !== "off",
        relayEndpoint,
        relayUseTls: relay === "wss",
        getTailscaleNetwork: () => ({ addresses: [], otherAddresses: new Set() }),
      });
      client = new DaemonClient({ url: `ws://127.0.0.1:${daemon.port}/ws` });
      await client.connect();
      const status = (await client.getHubStatus()).status;
      if (mode === "socks" && (relay === "ws" || relay === "wss"))
        expect(JSON.parse(logs[0])).toMatchObject({
          msg: "relay_control_connect_failed",
          reason: expect.stringContaining("Only SOCKS"),
        });
      else expect(logs).toHaveLength(0);
      if (hub === "none") expect(status.state).toBe("not_connected");
      else if (hub === "revoked") expect(status.state).toBe("revoked");
      else if (hub === "local" || mode === "bypass") {
        await expect
          .poll(async () => (await client!.getHubStatus()).status.state)
          .toBe("connected");
      } else if (mode === "socks") {
        expect(status.state).toBe("reconnecting");
        if (hub === "active") {
          expect(status.lastError).toContain("Only SOCKS");
          expect(JSON.parse(hubWarnings[0])).toMatchObject({
            msg: "hub_socket_connect_failed",
            reason: status.lastError,
          });
          expect(hubWarnings.join("")).not.toContain("fixture");
        }
      }
      if (mode === "mixed")
        await expect
          .poll(() => recorder.tunnels)
          .toEqual(expect.arrayContaining([relayEndpoint, hubEndpoint]));
      else expect(recorder.tunnels).toEqual([]);
      if (relay === "local" || mode === "bypass")
        await expect.poll(() => accepted.includes("relay")).toBe(true);
      if (mode !== "bypass")
        expect(dnsSpy.mock.calls.filter(([host]) => host.endsWith(".invalid"))).toHaveLength(0);
    } finally {
      dnsSpy.mockRestore();
      await client?.close();
      await daemon?.close();
      for (const socket of ws.clients) socket.terminate();
      ws.close();
      await rm(root, { recursive: true, force: true });
    }
  },
  30000,
);

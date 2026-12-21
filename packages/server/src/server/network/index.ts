import type { Agent } from "node:http";
import { createRoute, systemSnapshot, UnsupportedSocksProxyError } from "./mac-proxy.js";
import { readProxyConfig, type ProxyConfig } from "./proxy-config.js";
import {
  Agent as FetchAgent,
  ProxyAgent,
  EnvHttpProxyAgent,
  Pool,
  setGlobalDispatcher,
} from "undici";
import { HttpsProxyAgent } from "https-proxy-agent";

// Constructor errors can include a URL with credentials. Only expose known safe diagnostics.
export function webSocketSetupError(error: unknown): Error {
  return error instanceof UnsupportedSocksProxyError
    ? error
    : new Error("WebSocket setup failed. Check the endpoint and proxy configuration.");
}

interface ProxyEnvironment {
  httpProxy: string;
  httpsProxy: string;
  noProxy: string;
}

type Route = Awaited<ReturnType<typeof createRoute>>;
let route: Route | undefined;
let environment = readEnvironment(process.env, process.platform).environment;

function readEnvironment(
  env: NodeJS.ProcessEnv,
  platform: NodeJS.Platform,
): {
  environment: ProxyEnvironment;
  ignored: string[];
} {
  // process.env lookups are case-insensitive on Windows. Read each actual entry once.
  const values = new Map(
    Object.entries(env).map(([name, value]) => [
      platform === "win32" ? name.toLowerCase() : name,
      value,
    ]),
  );
  const ignored: string[] = [];
  function proxy(variable: string): string | undefined {
    const value = values.get(variable);
    if (value === undefined) return undefined;
    if (!value.trim()) return undefined;
    try {
      const url = new URL(value.includes("://") ? value : `http://${value}`);
      if (url.protocol !== "http:" && url.protocol !== "https:")
        throw new Error("Unsupported proxy protocol");
      decodeURIComponent(url.username);
      decodeURIComponent(url.password);
      return url.href;
    } catch {
      ignored.push(variable);
      return undefined;
    }
  }
  const httpProxy = proxy("http_proxy") ?? proxy("HTTP_PROXY") ?? "";
  return {
    environment: {
      httpProxy,
      httpsProxy: proxy("https_proxy") ?? proxy("HTTPS_PROXY") ?? httpProxy,
      noProxy: values.get("no_proxy") ?? values.get("NO_PROXY") ?? "",
    },
    ignored,
  };
}

function bypassList(noProxy: string): string {
  return noProxy.split(/[,\s]+/).includes("*") ? "*" : `${noProxy},localhost,127.0.0.1,[::1],::1`;
}

function proxyClient(origin: URL, options: object) {
  const pool = new Pool(origin, options);
  if (!origin.username && !origin.password) return pool;
  const credentials = `${decodeURIComponent(origin.username)}:${decodeURIComponent(origin.password)}`;
  const authorization = `Basic ${Buffer.from(credentials).toString("base64")}`;
  // This pool only sends CONNECT requests to this proxy, never requests to the origin.
  // undici's URL auth requires both fields; HTTP Basic also permits either field to be empty.
  return pool.compose(
    (dispatch) => (request, handler) =>
      dispatch(
        {
          ...request,
          headers: { ...request.headers, "proxy-authorization": authorization },
        },
        handler,
      ),
  );
}

/** Install once at startup; return ignored variable names for logging without exposing credentials. */
export function initializeEnvironmentProxy(
  env: NodeJS.ProcessEnv = process.env,
  platform: NodeJS.Platform = process.platform,
): string[] {
  route = undefined;
  const resolved = readEnvironment(env, platform);
  environment = resolved.environment;
  setGlobalDispatcher(environmentDispatcher(environment));
  return resolved.ignored;
}

function environmentDispatcher(settings: ProxyEnvironment) {
  return new EnvHttpProxyAgent({
    httpProxy: settings.httpProxy,
    httpsProxy: settings.httpsProxy,
    noProxy: bypassList(settings.noProxy),
    clientFactory: proxyClient,
  });
}

/** ws uses Node HTTP agents rather than the fetch dispatcher. */
export function webSocketProxyAgent(address: string): Agent | undefined {
  const url = new URL(address);
  if (route) {
    const endpoint = route.resolve(url);
    return endpoint ? new HttpsProxyAgent(endpoint) : undefined;
  }
  const hostname = url.hostname.toLowerCase();
  const port = url.port || (url.protocol === "wss:" ? "443" : "80");
  const entries = bypassList(environment.noProxy)
    .toLowerCase()
    .split(/[,\s]+/);
  if (
    entries.some((entry) => {
      if (entry === "*") return true;
      const match = entry.match(/^(.+):(\d+)$/);
      if (match && Number(match[2]) !== Number(port)) return false;
      const host = (match ? match[1]! : entry).replace(/^\*?\./, "");
      return host !== "" && (hostname === host || hostname.endsWith(`.${host}`));
    })
  )
    return undefined;
  const proxy = url.protocol === "wss:" ? environment.httpsProxy : environment.httpProxy;
  return proxy ? new HttpsProxyAgent(proxy) : undefined;
}

export async function initializeApplicationProxy(
  env: NodeJS.ProcessEnv = process.env,
  platform: NodeJS.Platform = process.platform,
  override?: ProxyConfig,
  snapshot: () => string | Promise<string> = systemSnapshot,
): Promise<string[]> {
  const config =
    override ?? (await readProxyConfig(env, platform, env.PASEO_DESKTOP_MANAGED === "1"));
  if (config.mode === "environment") return initializeEnvironmentProxy(env, platform);

  route = await createRoute(config, snapshot);
  setGlobalDispatcher(routeDispatcher(route));
  return [];
}

function routeDispatcher({ resolve }: Route) {
  // EnvHttpProxyAgent falls back to HTTP_PROXY when HTTPS is disabled on macOS.
  return new FetchAgent({
    factory(origin) {
      const endpoint = resolve(new URL(origin));
      return endpoint ? new ProxyAgent({ uri: endpoint, proxyTunnel: true }) : new Pool(origin);
    },
  });
}

/** CLI requests run outside the daemon. Keep their dispatcher local to the client. */
export async function createMacProxyFetch(
  snapshot: () => string | Promise<string> = systemSnapshot,
): Promise<typeof fetch> {
  const config = await readProxyConfig(process.env, process.platform, true);

  const dispatcher =
    config.mode === "environment"
      ? environmentDispatcher(readEnvironment(process.env, process.platform).environment)
      : routeDispatcher(await createRoute(config, snapshot));
  return (input, init) => {
    const options = { ...init, dispatcher };
    return fetch(input, options);
  };
}

/** Empty override values remove inherited proxy variables in the child. */
export function proxyOverrides(address: string): Record<string, string> | undefined {
  if (!route) return undefined;
  const url = new URL(address);
  const { http, https, bypass } = route.settings;
  const exceptions = new Set([
    "localhost",
    "127.0.0.1",
    "::1",
    ...bypass.map((host) => host.replace(/^\*\./, ".")),
  ]);
  // Pin explicit bypass for the known destination even if a CLI cannot match a
  // system wildcard. Never turn one host's exemption into a global bypass.
  if (!route.resolve(url)) exceptions.add(url.hostname);
  const noProxy = http || https ? [...exceptions].join(",") : "*";
  return {
    HTTP_PROXY: http,
    http_proxy: http,
    HTTPS_PROXY: https,
    https_proxy: https,
    ALL_PROXY: "",
    all_proxy: "",
    NO_PROXY: noProxy,
    no_proxy: noProxy,
  };
}

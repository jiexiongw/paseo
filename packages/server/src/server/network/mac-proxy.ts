import { promisify } from "node:util";
import { execFile } from "node:child_process";
import { BlockList, isIP } from "node:net";
import type { ProxyConfig } from "./proxy-config.js";

export class UnsupportedSocksProxyError extends Error {
  constructor() {
    super(
      "Only SOCKS is configured for this destination. Select a supported HTTP proxy in proxy.json and restart the daemon.",
    );
  }
}

export async function systemSnapshot(): Promise<string> {
  const { stdout } = await promisify(execFile)("/usr/sbin/scutil", ["--proxy"], {
    encoding: "utf8",
    timeout: 2000,
    maxBuffer: 256 * 1024,
    env: {},
  });
  return stdout;
}

function exception(pattern: string) {
  const [address, prefix] = pattern.split("/");
  if (prefix !== undefined) {
    const family = isIP(address) === 6 ? "ipv6" : "ipv4";
    const range = new BlockList();
    if (!/^\d+$/.test(prefix)) throw new Error("Invalid network prefix");
    // macOS also emits abbreviated networks such as 169.254/16.
    const octets = address.split(".");
    const network =
      family === "ipv4" && octets.length < 4 ? address + ".0".repeat(4 - octets.length) : address;
    range.addSubnet(network, Number(prefix), family);
    return (host: string) => isIP(host) !== 0 && range.check(host, family);
  }
  const parts = pattern.toLowerCase().split("*");
  return (host: string) => {
    let offset = 0;
    for (const [i, part] of parts.entries()) {
      if (i === parts.length - 1)
        return (
          host.length - part.length >= offset && host.endsWith(part) && (i > 0 || host === part)
        );
      const index = host.indexOf(part, offset);
      if (index < 0 || (i === 0 && index !== 0)) return false;
      offset = index + part.length;
    }
    return false;
  };
}

function parseSystem(raw: string) {
  if (!/^<dictionary>\s*\{[\s\S]*\}$/.test(raw.trim())) throw new Error();
  const fields = new Map<string, string>();
  const bypass: string[] = [];
  // Interface-specific dictionaries are not global defaults. Only consume root
  // scalars and the immediate entries of the root ExceptionsList.
  let depth = 1;
  let exceptions = false;
  for (const rawLine of raw.trim().split("\n").slice(1)) {
    const line = rawLine.trim();
    if (line === "}") {
      depth--;
      if (depth === 1) exceptions = false;
      continue;
    }
    const pair = line.match(/^(.+?)\s+:\s+(.*)$/);
    if (!pair) continue;
    const [, key, value] = pair;
    if (/^<(array|dictionary)>\s*\{$/.test(value)) {
      if (depth === 1) exceptions = key === "ExceptionsList" && value.startsWith("<array>");
      depth++;
    } else if (depth === 1) fields.set(key, value);
    else if (depth === 2 && exceptions && /^\d+$/.test(key)) bypass.push(value);
  }
  if (depth !== 0) throw new Error("Unbalanced proxy dictionary");
  if (["ProxyAutoConfigEnable", "ProxyAutoDiscoveryEnable"].some((key) => fields.get(key) === "1"))
    throw new Error("Unsupported automatic proxy");
  function endpoint(kind: string) {
    if (fields.get(kind + "Enable") !== "1") return "";
    const host = fields.get(kind + "Proxy") ?? "";
    const port = fields.get(kind + "Port") ?? "";
    if (!/^[0-9]+$/.test(port) || Number(port) < 1 || Number(port) > 65535 || !host)
      throw new Error();
    const name = isIP(host) === 6 ? "[" + host + "]" : host;
    if (
      !/^[a-zA-Z0-9.-]+$/.test(name) &&
      !(name.startsWith("[") && name.endsWith("]") && isIP(name.slice(1, -1)) === 6)
    )
      throw new Error();
    // HTTPSProxy is an HTTP CONNECT endpoint for HTTPS destinations.
    return new URL("http://" + name + ":" + port).origin;
  }
  return {
    socks: fields.get("SOCKSEnable") === "1",
    http: endpoint("HTTP"),
    https: endpoint("HTTPS"),
    simple: fields.get("ExcludeSimpleHostnames") === "1",
    bypass,
  };
}

export async function createRoute(
  config: Exclude<ProxyConfig, { mode: "environment" }>,
  snapshot: () => string | Promise<string>,
) {
  try {
    const settings =
      config.mode === "system"
        ? parseSystem(await snapshot())
        : {
            http: config.mode === "manual" ? config.url : "",
            https: config.mode === "manual" ? config.url : "",
            simple: false,
            socks: false,
            bypass: config.mode === "manual" ? config.bypass : [],
          };
    const exceptions = settings.bypass.map(exception);
    function resolve(url: URL) {
      const host = url.hostname
        .toLowerCase()
        .replace(/^\[|\]$/g, "")
        .replace(/\.$/, "");
      if (
        host === "localhost" ||
        host.endsWith(".localhost") ||
        host === "::1" ||
        (isIP(host) === 4 && host.startsWith("127.")) ||
        (settings.simple && !host.includes(".") && !isIP(host)) ||
        exceptions.some((match) => match(host))
      )
        return "";
      const proxy =
        url.protocol === "https:" || url.protocol === "wss:" ? settings.https : settings.http;
      if (!proxy && settings.socks) throw new UnsupportedSocksProxyError();
      return proxy;
    }
    return { resolve, settings };
  } catch {
    throw new Error(
      "Cannot resolve macOS HTTP proxies (check system settings, PAC, WPAD or SOCKS). Select manual, direct or environment in proxy.json.",
    );
  }
}

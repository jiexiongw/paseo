import type { PluginServerContext } from "@getpaseo/plugin/server";
import { inputSchema, type UsageInput } from "./shared/input.js";
import { fetchUsage, runGrokUsage, discover, discoverSession } from "./server/usage.js";

export default function contribute(server: PluginServerContext) {
  server.registerUsageSource({
    id: "grok",
    label: "Grok",
    icon: "icon.svg",
    input: inputSchema,
    discover: (scope) => (scope.kind === "global" ? discover() : discoverSession(scope)),
    fetch: (input: UsageInput) =>
      fetchUsage(input, fetch, () =>
        runGrokUsage(undefined, server.proxyOverrides?.("https://cli-chat-proxy.grok.com")),
      ),
  });
  return () => {};
}

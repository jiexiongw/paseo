import { readFile } from "node:fs/promises";
import path from "node:path";
import { z } from "zod";
import { resolvePaseoHome } from "../paseo-home.js";

const schema = z.discriminatedUnion("mode", [
  z.object({ mode: z.literal("system") }).strict(),
  z.object({ mode: z.literal("environment") }).strict(),
  z.object({ mode: z.literal("direct") }).strict(),
  z
    .object({
      mode: z.literal("manual"),
      url: z.string().regex(/^https?:\/\/(?:[a-zA-Z0-9.-]+|\[[a-fA-F0-9:]+\])(?::\d+)?\/?$/),
      bypass: z.array(z.string().regex(/^(?:\*\.)?[a-zA-Z0-9.-]+$/)).default([]),
    })
    .strict(),
]);
export type ProxyConfig = z.infer<typeof schema>;

export function parseProxyConfig(value: unknown): ProxyConfig {
  try {
    const config = schema.parse(value);
    if (config.mode === "manual") {
      const url = new URL(config.url);
      if (url.port === "0") throw new Error();
      config.url = url.origin;
    }
    return config;
  } catch {
    throw new Error("Invalid proxy.json");
  }
}

export async function readProxyConfig(
  env: NodeJS.ProcessEnv,
  platform: NodeJS.Platform,
  desktop: boolean,
): Promise<ProxyConfig> {
  if (platform !== "darwin") return { mode: "environment" };
  try {
    return parseProxyConfig(
      JSON.parse(await readFile(path.join(resolvePaseoHome(env), "proxy.json"), "utf8")),
    );
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === "ENOENT")
      return { mode: desktop ? "system" : "environment" };
    // JSON parser errors may include raw configuration.
  }
  throw new Error("Cannot read or validate proxy.json");
}

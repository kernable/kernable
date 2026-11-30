// The kit's MCP tools (mcp-tools.json, a copy of kits/fixtures/mcp-tools.json): what an AI agent
// may call for a person: the reads as soon as the app switches MCP on, the writes that change who
// may do what once allowed (`mcp: { allow: ["kit.groups"] }`). Sign-in, passwords, keys and the
// like are never tools.

import { readFileSync } from "node:fs";

import type { Domain, JsonSchema, ToolOptions } from "@kernable/sdk";

/** One tool as `mcp-tools.json` describes it. */
export interface KitTool {
  type: string;
  kind: "command" | "query";
  /** The writes that change who may do what: offered only when the app allows the area. */
  area?: string;
  description: string;
  input?: JsonSchema;
  aggregateIdField?: string;
  destructive?: boolean;
}

/** The kit's tools, as the file lists them. */
export const KIT_TOOLS: KitTool[] = JSON.parse(readFileSync(new URL("./mcp-tools.json", import.meta.url), "utf8")).tools;

/** Declares the kit's tools on its domains (each off until an app names its area). */
export function declareKitTools(domains: Domain[]): void {
  for (const t of KIT_TOOLS) {
    const [name, type] = t.type.split(".");
    const domain = domains.find((d) => d.name === name);
    if (!domain) throw new Error(`the kit's tool ${t.type}: no domain ${name}`);
    const options: ToolOptions = {
      description: t.description,
      ...(t.area ? { area: t.area } : {}),
      ...(t.input ? { input: t.input } : {}),
      ...(t.aggregateIdField ? { aggregateId: t.aggregateIdField } : {}),
      ...(t.destructive ? { destructive: true } : {}),
    };
    if (t.kind === "query") domain.query(type).tool(options);
    else domain.command(type).tool(options);
  }
}

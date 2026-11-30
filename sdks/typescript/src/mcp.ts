// MCP (Model Context Protocol): an app's commands and queries as tools for AI agents. The
// protocol is implemented here (JSON-RPC 2.0 over stdio or Streamable HTTP), without an MCP
// library: initialize, ping, tools/list and tools/call. Switched on per app (`AppOptions.mcp`,
// `KERNABLE_MCP`); only commands and queries declared with a tool are offered.

import { createHash, randomUUID } from "node:crypto";
import { createServer, type IncomingMessage, type Server, type ServerResponse } from "node:http";
import { createInterface } from "node:readline";

import { NotSettled, Rejected, domain, type Domain, type Kernable, type Outcome, type RequestContext, type StoredEvent } from "./index.ts";
import type { JsonSchema, Once, ToolOptions } from "./messages.ts";

/** The MCP protocol versions this server speaks, newest first. */
export const MCP_VERSIONS = ["2025-11-25", "2025-06-18", "2025-03-26"];

/**
 * MCP for an app (`AppOptions.mcp`): off by default. `KERNABLE_MCP` overrides `enabled`,
 * `transport`, `host` and `port`: `off`, `on`, `stdio`, `http`, `http:<port>` or
 * `http:<host>:<port>`, so operations switch it per environment without a code change.
 *
 * ```ts
 * kernable.app({ domains: [shop], mcp: { enabled: true, transport: "http", port: 7700,
 *   authenticate: async (req) => ({ senderIdentity: await whoIs(req.headers.authorization) }) } });
 * ```
 *
 * Every call is a normal command or query, signed with the app's key; the agent's client is
 * recorded in its context's `attributes` (`mcp.client`, `mcp.tool`), the person in
 * `senderIdentity`, so middleware decides as for any request.
 */
export interface McpOptions {
  /** Serve the app's tools (default false). */
  enabled?: boolean;
  /** `stdio` (the agent starts the app and talks over stdin/stdout) or `http` (default). */
  transport?: "stdio" | "http";
  /** HTTP: the port (default 7700). */
  port?: number;
  /** HTTP: the address to listen on (default `127.0.0.1`). */
  host?: string;
  /** HTTP: the endpoint's path (default `/mcp`). */
  path?: string;
  /** The server's name for clients (default: the app's service). */
  name?: string;
  /** What the model should know about the tools as a whole. */
  instructions?: string;
  /** The request context of every call: with stdio, the person the agent works for (`senderIdentity`). */
  context?: RequestContext;
  /**
   * HTTP: who the person is, from the request (its `Authorization` header, say): their request
   * context, merged over `context`. Return nothing or throw to refuse the request (401).
   * Without it, every HTTP request runs with `context` alone.
   */
  authenticate?: (req: IncomingMessage) => RequestContext | undefined | null | Promise<RequestContext | undefined | null>;
  /** HTTP: browser origins allowed to call (the `Origin` header); requests from any other are refused. Default: none. */
  origins?: string[];
  /** The domain of the approvals (`ToolOptions.approval`), default `mcp`. */
  approvals?: string;
  /**
   * Tools that need allowing (`ToolOptions.area`), allowed by their area: the kit's writes that
   * change who may do what (`kit.groups`, `kit.invitations`, `kit.memberships`; `kit` for all of
   * them), or `kernable` for the event and process tools without a middleware on an open
   * endpoint. Every other tool is offered as soon as MCP is on.
   */
  allow?: string[];
  /**
   * A middleware checks every request per person (the kit's, or your own): the event and
   * process tools are then offered on any endpoint. Detected when one of the app's listeners
   * checks `*` or `kernable.*` (the kit does); say `true` when the middleware runs in another
   * service.
   */
  checked?: boolean;
}

/** `McpOptions` with `KERNABLE_MCP` applied; undefined when off. */
export interface McpSettings {
  transport: "stdio" | "http";
  host: string;
  port: number;
  path: string;
  options: McpOptions;
}

/** Reads `KERNABLE_MCP` over the app's options: the settings, or undefined when MCP is off. */
export function mcpSettings(options: McpOptions | undefined, env = process.env.KERNABLE_MCP): McpSettings | undefined {
  const o = options ?? {};
  let enabled = o.enabled ?? false;
  let transport = o.transport ?? "http";
  let host = o.host ?? "127.0.0.1";
  let port = o.port ?? 7700;
  const value = env?.trim();
  if (value) {
    const [kind, ...rest] = value.split(":");
    if (kind === "off") enabled = false;
    else if (kind === "on") enabled = true;
    else if (kind === "stdio" && rest.length === 0) [enabled, transport] = [true, "stdio"];
    else if (kind === "http" && rest.length <= 2) {
      [enabled, transport] = [true, "http"];
      if (rest.length === 2) host = rest[0];
      if (rest.length) port = Number(rest.at(-1));
    } else throw new Error(`KERNABLE_MCP: off, on, stdio, http, http:<port> or http:<host>:<port>, not ${JSON.stringify(value)}`);
  }
  if (!enabled) return undefined;
  if (!Number.isInteger(port) || port < 0 || port > 65535) throw new Error(`MCP: a port from 0 to 65535, not ${port}`);
  return { transport, host, port, path: o.path ?? "/mcp", options: o };
}

/** A tool as offered: its MCP description and what it runs. */
export interface McpTool {
  name: string;
  title?: string;
  description: string;
  inputSchema: JsonSchema;
  outputSchema?: JsonSchema;
  annotations: Record<string, unknown>;
  kind: "command" | "query" | "approval";
  domain: string;
  type: string;
  aggregateType?: string;
  once: Once;
  def: ToolOptions;
}

const TOOL_NAME = /^[A-Za-z0-9_-]{1,64}$/;
const REQUEST_ID = "request_id";
/** The tool the model asks how an approval stands. */
export const APPROVAL_TOOL = "mcp_approval";

/** The tools the domains declare, checked: unique names, a known aggregate for each command. */
export function toolsOf(domains: Domain[], approvals = "mcp", allow: string[] = []): McpTool[] {
  const tools: McpTool[] = [];
  const covers = (name: string, area: string) => area === name || area.startsWith(`${name}.`);
  const offered = (def: ToolOptions | undefined): def is ToolOptions => !!def && (!def.area || allow.some((a) => covers(a, def.area!)));
  for (const d of domains) {
    if (d.name === approvals) continue;
    for (const [type, schema] of d.commands) {
      const def = schema.toolOf;
      if (!offered(def)) continue;
      let aggregateType = def.aggregate;
      if (!aggregateType) {
        const handling = d.aggregates.filter((a) => a.handlers.has(type));
        if (handling.length !== 1) {
          throw new Error(`MCP tool ${d.name}.${type}: ${handling.length ? "several aggregates handle it" : "no aggregate of the domain handles it"}: name one (\`aggregate\`)`);
        }
        aggregateType = handling[0].name;
      }
      const once = def.once ?? "field";
      tools.push({
        ...describe(d.name, type, def),
        inputSchema: inputOf(def.input, once),
        annotations: { readOnlyHint: false, destructiveHint: def.destructive ?? false, idempotentHint: once !== "none", openWorldHint: false },
        kind: "command",
        domain: d.name,
        type,
        aggregateType,
        once,
        def,
      });
    }
    for (const [type, schema] of d.queries) {
      const def = schema.toolOf;
      if (!offered(def)) continue;
      tools.push({
        ...describe(d.name, type, def),
        inputSchema: inputOf(def.input, "none"),
        ...(def.output ? { outputSchema: def.output } : {}),
        annotations: { readOnlyHint: true, openWorldHint: false },
        kind: "query",
        domain: d.name,
        type,
        once: "none",
        def,
      });
    }
  }
  if (tools.some((t) => t.def.approval)) {
    const def: ToolOptions = {
      description: "How a call that needed a person's approval stands: pending, declined, or carried out with its result. Ask again later while it is pending.",
      title: "Approval status",
      input: { type: "object", properties: { approval_id: { type: "string", description: "The ID the tool answered with." } }, required: ["approval_id"], additionalProperties: false },
    };
    tools.push({
      ...describe(approvals, "GetApproval", { ...def, name: APPROVAL_TOOL }),
      inputSchema: def.input!,
      annotations: { readOnlyHint: true, openWorldHint: false },
      kind: "approval",
      domain: approvals,
      type: "GetApproval",
      once: "none",
      def,
    });
  }
  const seen = new Set<string>();
  for (const t of tools) {
    if (!TOOL_NAME.test(t.name)) throw new Error(`MCP tool name ${JSON.stringify(t.name)}: letters, digits, _ and -, up to 64 (set \`name\`)`);
    if (seen.has(t.name)) throw new Error(`MCP: two tools are named ${t.name} (set \`name\` on one)`);
    seen.add(t.name);
  }
  return tools;
}

function describe(domain: string, type: string, def: ToolOptions) {
  if (!def.description?.trim()) throw new Error(`MCP tool ${domain}.${type}: a description, for the model`);
  return { name: def.name ?? `${domain}_${type}`, ...(def.title ? { title: def.title } : {}), description: def.description };
}

/** The input schema as offered: an object, with `request_id` for `once: "field"`. */
function inputOf(input: JsonSchema | undefined, once: Once): JsonSchema {
  const schema: JsonSchema = { type: "object", ...(input ?? {}) };
  if (schema.type !== "object") throw new Error("an MCP tool's input is an object schema");
  if (once !== "field") return schema;
  const properties = { ...((schema.properties as Record<string, JsonSchema>) ?? {}) };
  if (properties[REQUEST_ID]) throw new Error(`an MCP tool with once: "field" has no input field ${REQUEST_ID} of its own`);
  properties[REQUEST_ID] = {
    type: "string",
    minLength: 1,
    maxLength: 200,
    description: "A new unique ID for this request. Reuse the same ID only to retry this very request (after a timeout, say): it then runs once.",
  };
  return { ...schema, properties, required: [...((schema.required as string[]) ?? []), REQUEST_ID] };
}

/** What is wrong with `value` against `schema` (the keywords `ToolOptions.input` lists); empty when nothing. */
export function checkSchema(value: unknown, schema: JsonSchema, at = "input"): string[] {
  const errors: string[] = [];
  const type = schema.type as string | string[] | undefined;
  if (type !== undefined) {
    const types = Array.isArray(type) ? type : [type];
    if (!types.some((t) => isType(value, t))) return [`${at}: must be ${types.join(" or ")}`];
  }
  if (schema.const !== undefined && JSON.stringify(schema.const) !== JSON.stringify(value)) errors.push(`${at}: must be ${JSON.stringify(schema.const)}`);
  if (Array.isArray(schema.enum) && !schema.enum.some((e) => JSON.stringify(e) === JSON.stringify(value))) {
    errors.push(`${at}: must be one of ${schema.enum.map((e) => JSON.stringify(e)).join(", ")}`);
  }
  if (typeof value === "number") {
    if (typeof schema.minimum === "number" && value < schema.minimum) errors.push(`${at}: at least ${schema.minimum}`);
    if (typeof schema.maximum === "number" && value > schema.maximum) errors.push(`${at}: at most ${schema.maximum}`);
  }
  if (typeof value === "string") {
    const length = [...value].length;
    if (typeof schema.minLength === "number" && length < schema.minLength) errors.push(`${at}: at least ${schema.minLength} characters`);
    if (typeof schema.maxLength === "number" && length > schema.maxLength) errors.push(`${at}: at most ${schema.maxLength} characters`);
    if (typeof schema.pattern === "string" && !new RegExp(schema.pattern, "u").test(value)) errors.push(`${at}: must match ${schema.pattern}`);
  }
  if (Array.isArray(value)) {
    if (typeof schema.minItems === "number" && value.length < schema.minItems) errors.push(`${at}: at least ${schema.minItems} items`);
    if (typeof schema.maxItems === "number" && value.length > schema.maxItems) errors.push(`${at}: at most ${schema.maxItems} items`);
    if (schema.items && typeof schema.items === "object") value.forEach((v, i) => errors.push(...checkSchema(v, schema.items as JsonSchema, `${at}[${i}]`)));
  }
  if (value !== null && typeof value === "object" && !Array.isArray(value)) {
    const object = value as Record<string, unknown>;
    const properties = (schema.properties as Record<string, JsonSchema>) ?? {};
    for (const name of (schema.required as string[]) ?? []) if (object[name] === undefined) errors.push(`${at}.${name}: required`);
    for (const [name, v] of Object.entries(object)) {
      if (properties[name]) errors.push(...checkSchema(v, properties[name], `${at}.${name}`));
      else if (schema.additionalProperties === false) errors.push(`${at}.${name}: not expected`);
      else if (schema.additionalProperties && typeof schema.additionalProperties === "object") {
        errors.push(...checkSchema(v, schema.additionalProperties as JsonSchema, `${at}.${name}`));
      }
    }
  }
  return errors;
}

function isType(value: unknown, type: string): boolean {
  switch (type) {
    case "object": return value !== null && typeof value === "object" && !Array.isArray(value);
    case "array": return Array.isArray(value);
    case "string": return typeof value === "string";
    case "integer": return Number.isInteger(value);
    case "number": return typeof value === "number" && Number.isFinite(value);
    case "boolean": return typeof value === "boolean";
    case "null": return value === null;
    default: return true;
  }
}

/** JSON with its object keys sorted, so equal arguments hash alike. */
function canonical(value: unknown): string {
  if (Array.isArray(value)) return `[${value.map(canonical).join(",")}]`;
  if (value !== null && typeof value === "object") {
    const o = value as Record<string, unknown>;
    return `{${Object.keys(o).sort().filter((k) => o[k] !== undefined).map((k) => `${JSON.stringify(k)}:${canonical(o[k])}`).join(",")}}`;
  }
  return JSON.stringify(value);
}

function digest(...parts: string[]): string {
  const h = createHash("sha256");
  for (const p of parts) h.update(p).update("\0");
  return h.digest("hex").slice(0, 32);
}

/** The command ID of a tool call: the same for a retried call (`once`), else new. */
export function commandIdOf(tool: McpTool, args: Record<string, unknown>, now = Date.now()): string {
  switch (tool.once) {
    case "field": return `mcp-${digest(tool.name, String(args[REQUEST_ID]))}`;
    case "args": {
      const { [REQUEST_ID]: _, ...data } = args;
      return `mcp-${digest(tool.name, canonical(data), new Date(now).toISOString().slice(0, 10))}`;
    }
    default: return randomUUID();
  }
}

/** A tool's answer (`tools/call` result). */
interface ToolResult {
  content: { type: "text"; text: string }[];
  structuredContent?: Record<string, unknown>;
  isError?: boolean;
}

function answer(structured: Record<string, unknown>, text = JSON.stringify(structured)): ToolResult {
  return { content: [{ type: "text", text }], structuredContent: structured };
}

function refusal(code: string, message: string): ToolResult {
  return { content: [{ type: "text", text: `${code}: ${message}` }], structuredContent: { code, message }, isError: true };
}

/** The events of a committed command, for the model: vault fields are `null`, listed in `redacted`. */
function eventsOf(events: StoredEvent[]) {
  return events.map((e) => ({
    type: e.type,
    aggregateType: e.aggregateType,
    aggregateId: e.aggregateId,
    data: e.data,
    ...(e.redacted.length ? { redacted: e.redacted } : {}),
  }));
}

function outcomeOf(outcome: Outcome): ToolResult {
  if (!outcome.committed) return refusal(outcome.code, outcome.message);
  return answer({ committed: true, events: eventsOf(outcome.events), position: outcome.events.at(-1)?.position ?? null });
}

/** A JSON-RPC message (request, notification or response). */
type Message = { jsonrpc?: string; id?: string | number | null; method?: string; params?: Record<string, unknown> };
type Reply = { jsonrpc: "2.0"; id: string | number | null; result?: unknown; error?: { code: number; message: string } };

/** Who calls: the client (from `initialize`) and the person's request context. */
interface Caller {
  client?: string;
  context: RequestContext;
}

/** The protocol: answers JSON-RPC messages with the app's tools. One per app; transports call `handle`. */
export class McpServer {
  readonly tools: McpTool[];
  private readonly byName: Map<string, McpTool>;
  private readonly kernable: Kernable;
  private readonly settings: McpSettings;
  private readonly name: string;
  private readonly version: string;
  private http?: Server;
  private readonly sessions = new Map<string, string | undefined>();
  /** Called when stdin ends (the agent is gone): the app stops. */
  onClosed?: () => void;

  constructor(kernable: Kernable, settings: McpSettings, tools: McpTool[], name: string, version: string) {
    this.kernable = kernable;
    this.settings = settings;
    this.tools = tools;
    this.byName = new Map(tools.map((t) => [t.name, t]));
    this.name = name;
    this.version = version;
  }

  /** Where it serves, for the app's overview. */
  get where(): string {
    const s = this.settings;
    if (s.transport === "stdio") return "stdio";
    const address = this.http?.address();
    const port = address && typeof address === "object" ? address.port : s.port;
    return `http://${s.host.includes(":") ? `[${s.host}]` : s.host}:${port}${s.path}`;
  }

  /** Starts the transport. HTTP: resolves once listening (rejects if the port is taken). */
  async start(): Promise<void> {
    if (this.settings.transport === "stdio") {
      const lines = createInterface({ input: process.stdin, crlfDelay: Infinity });
      const caller: Caller = { context: this.settings.options.context ?? {} };
      lines.on("line", (line) => {
        if (!line.trim()) return;
        void this.receive(line, caller).then((reply) => {
          if (reply !== undefined) process.stdout.write(`${JSON.stringify(reply)}\n`);
        });
      });
      lines.on("close", () => this.onClosed?.());
      return;
    }
    const server = createServer((req, res) => void this.serve(req, res));
    this.http = server;
    await new Promise<void>((resolve, reject) => {
      server.once("error", reject);
      server.listen(this.settings.port, this.settings.host, () => {
        server.off("error", reject);
        resolve();
      });
    });
  }

  /** Stops the HTTP server (stdio ends with the process). */
  stop(): void {
    this.http?.close();
    this.http?.closeAllConnections();
  }

  /** One line or body of JSON: its reply, or nothing for a notification. */
  private async receive(text: string, caller: Caller): Promise<Reply | undefined> {
    let message: Message;
    try {
      message = JSON.parse(text);
    } catch {
      return { jsonrpc: "2.0", id: null, error: { code: -32700, message: "not JSON" } };
    }
    if (Array.isArray(message) || message === null || typeof message !== "object") {
      return { jsonrpc: "2.0", id: null, error: { code: -32600, message: "one JSON-RPC message per request (no batches)" } };
    }
    return this.handle(message, caller);
  }

  /** Answers one JSON-RPC message; nothing for a notification or a response. */
  async handle(message: Message, caller: Caller): Promise<Reply | undefined> {
    const id = message.id;
    if (message.method === undefined) return undefined; // a response to nothing we asked
    if (id === undefined || id === null) return undefined; // a notification: initialized, cancelled
    const reply = (result: unknown): Reply => ({ jsonrpc: "2.0", id, result });
    const fail = (code: number, text: string): Reply => ({ jsonrpc: "2.0", id, error: { code, message: text } });
    const params = message.params ?? {};
    switch (message.method) {
      case "initialize": {
        const asked = typeof params.protocolVersion === "string" ? params.protocolVersion : "";
        const info = params.clientInfo as { name?: string; version?: string } | undefined;
        if (info?.name) caller.client = info.version ? `${info.name} ${info.version}` : info.name;
        return reply({
          protocolVersion: MCP_VERSIONS.includes(asked) ? asked : MCP_VERSIONS[0],
          capabilities: { tools: { listChanged: false } },
          serverInfo: { name: this.name, version: this.version },
          ...(this.settings.options.instructions ? { instructions: this.settings.options.instructions } : {}),
        });
      }
      case "ping":
        return reply({});
      case "tools/list":
        return reply({
          tools: this.tools.map((t) => ({
            name: t.name,
            ...(t.title ? { title: t.title } : {}),
            description: t.description,
            inputSchema: t.inputSchema,
            ...(t.outputSchema ? { outputSchema: t.outputSchema } : {}),
            annotations: t.annotations,
          })),
        });
      case "tools/call": {
        const tool = typeof params.name === "string" ? this.byName.get(params.name) : undefined;
        if (!tool) return fail(-32602, `no tool ${JSON.stringify(params.name)}`);
        const args = params.arguments ?? {};
        if (args === null || typeof args !== "object" || Array.isArray(args)) return reply(refusal("invalid_input", "the arguments are an object"));
        return reply(await this.call(tool, args as Record<string, unknown>, caller));
      }
      default:
        return fail(-32601, `no method ${message.method}`);
    }
  }

  /** Runs a tool: checks the input, then submits the command (or holds it for approval) or asks the query. */
  async call(tool: McpTool, args: Record<string, unknown>, caller: Caller): Promise<ToolResult> {
    const errors = checkSchema(args, tool.inputSchema);
    if (errors.length) return refusal("invalid_input", errors.join("; "));
    const base = this.settings.options.context ?? {};
    const context: RequestContext = {
      ...base,
      ...caller.context,
      attributes: { ...base.attributes, ...caller.context.attributes, "mcp.tool": tool.name, ...(caller.client ? { "mcp.client": caller.client } : {}) },
    };
    // The call runs in the person's tenant, if their context names one; else in the client's.
    const tenant = context.senderTenant ? { tenant: context.senderTenant } : {};
    try {
      if (tool.kind === "approval") return await this.approvalStatus(String(args.approval_id), context, tenant);
      if (tool.kind === "query") {
        const data = await this.kernable.query({ domain: tool.domain, type: tool.type, data: args, context, ...tenant });
        return answer(data !== null && typeof data === "object" && !Array.isArray(data) ? (data as Record<string, unknown>) : { result: data });
      }
      const { [REQUEST_ID]: _, ...data } = args;
      const commandId = commandIdOf(tool, args);
      let aggregateId: string;
      const which = tool.def.aggregateId;
      if (typeof which === "function") aggregateId = which(data);
      else if (typeof which === "string") aggregateId = data[which] as string;
      else if (typeof data.id === "string" && data.id) aggregateId = data.id;
      else aggregateId = `${tool.aggregateType}-${commandId.replace(/^mcp-/, "").slice(0, 16)}`;
      if (typeof aggregateId !== "string" || !aggregateId) return refusal("invalid_input", "the input names no aggregate (its ID)");
      const command = { domain: tool.domain, aggregateType: tool.aggregateType!, aggregateId, type: tool.type, data, id: commandId };
      const held = tool.def.approval?.(data);
      if (held) return await this.hold(tool, command, held === true ? "needs a person's approval" : String(held), context, tenant);
      return outcomeOf(await this.kernable.submit({ ...command, context, ...tenant }));
    } catch (err) {
      if (err instanceof NotSettled) return outcomeOf(err.outcome);
      if (err instanceof Rejected) return refusal(err.code, err.message);
      return refusal("unavailable", (err as Error).message ?? String(err));
    }
  }

  /** Records the call for a person to approve; the model gets its ID. */
  private async hold(tool: McpTool, command: { domain: string; aggregateType: string; aggregateId: string; type: string; data: unknown; id: string }, reason: string, context: RequestContext, tenant: { tenant?: string }): Promise<ToolResult> {
    const approvals = this.settings.options.approvals ?? "mcp";
    const id = `a-${command.id.replace(/^mcp-/, "").slice(0, 24)}`;
    const outcome = await this.kernable.submit({
      domain: approvals,
      aggregateType: "approval",
      aggregateId: id,
      type: "Request",
      id: `${command.id}-approval`,
      data: { tool: tool.name, reason, command },
      context,
      ...tenant,
    });
    if (!outcome.committed && outcome.code !== "approval_exists") return refusal(outcome.code, outcome.message);
    return answer(
      { approval_id: id, state: "pending", reason },
      `Not carried out yet: ${reason}. A person has to approve it. Approval ID: ${id}. Ask ${APPROVAL_TOOL} with this ID how it stands; do not call the tool again for it.`,
    );
  }

  private async approvalStatus(id: string, context: RequestContext, tenant: { tenant?: string }): Promise<ToolResult> {
    const approvals = this.settings.options.approvals ?? "mcp";
    const row = await this.kernable.query({ domain: approvals, type: "GetApproval", data: { id }, context, ...tenant });
    if (!row) return refusal("not_found", `no approval ${id}`);
    return answer(row as Record<string, unknown>);
  }

  /** HTTP: the Streamable HTTP transport, JSON answers only (no server-sent stream). */
  private async serve(req: IncomingMessage, res: ServerResponse): Promise<void> {
    const s = this.settings;
    const send = (status: number, body?: unknown, headers: Record<string, string> = {}) => {
      res.writeHead(status, { ...(body === undefined ? {} : { "content-type": "application/json" }), ...headers });
      res.end(body === undefined ? undefined : JSON.stringify(body));
    };
    const url = new URL(req.url ?? "/", "http://localhost");
    if (url.pathname !== s.path) return send(404, { error: "not found" });
    // Against DNS rebinding: a browser's request comes with its origin, which must be allowed.
    const origin = req.headers.origin;
    if (origin && !(s.options.origins ?? []).includes(origin)) return send(403, { error: "origin not allowed" });
    if (req.method === "GET") return send(405, undefined, { allow: "POST, DELETE" });
    if (req.method === "DELETE") {
      const session = req.headers["mcp-session-id"];
      if (typeof session === "string") this.sessions.delete(session);
      return send(200);
    }
    if (req.method !== "POST") return send(405, undefined, { allow: "POST, DELETE" });
    const version = req.headers["mcp-protocol-version"];
    if (typeof version === "string" && !MCP_VERSIONS.includes(version)) return send(400, { error: `protocol version ${version} is not supported` });
    let context: RequestContext = {};
    if (s.options.authenticate) {
      try {
        const who = await s.options.authenticate(req);
        if (!who) return send(401, { error: "not authenticated" });
        context = who;
      } catch (err) {
        return send(401, { error: (err as Error).message || "not authenticated" });
      }
    }
    const chunks: Buffer[] = [];
    let size = 0;
    for await (const chunk of req) {
      size += (chunk as Buffer).length;
      if (size > 4 * 1024 * 1024) return send(413, { error: "the request is too large" });
      chunks.push(chunk as Buffer);
    }
    let session = typeof req.headers["mcp-session-id"] === "string" ? (req.headers["mcp-session-id"] as string) : undefined;
    const caller: Caller = { client: session ? this.sessions.get(session) : undefined, context };
    let message: Message;
    try {
      message = JSON.parse(Buffer.concat(chunks).toString("utf8"));
    } catch {
      return send(400, { jsonrpc: "2.0", id: null, error: { code: -32700, message: "not JSON" } });
    }
    if (Array.isArray(message) || message === null || typeof message !== "object") {
      return send(400, { jsonrpc: "2.0", id: null, error: { code: -32600, message: "one JSON-RPC message per request (no batches)" } });
    }
    const reply = await this.handle(message, caller);
    const headers: Record<string, string> = {};
    if (message.method === "initialize" && reply?.result) {
      session = randomUUID();
      this.sessions.set(session, caller.client);
      // Sessions only name the client for the record; a few thousand at most are remembered.
      if (this.sessions.size > 4096) this.sessions.delete(this.sessions.keys().next().value!);
      headers["mcp-session-id"] = session;
    }
    if (reply === undefined) return send(202, undefined, headers);
    return send(200, reply, headers);
  }
}

/** An approval as `GetApproval` answers it (and `mcp_approval` tells the model). */
export interface ApprovalRow {
  id: string;
  state: "pending" | "approved" | "declined" | "carried_out" | "failed";
  tool: string;
  reason: string;
  requested_by: string | null;
  requested_at: string;
  decided_by: string | null;
  note: string | null;
  /** Once carried out: committed, or the command's rejection. */
  result: { committed: boolean; code?: string; message?: string; position?: number } | null;
}

/** Who asked for a held call, as their request named them: the approved command runs so. */
type Requester = { tenant: string | null; identity: string | null; account: string | null; session: string | null; bypass?: boolean };
type ApprovalState = { state: "none" | "pending" | "granted" | "declined" | "done"; command?: Held; as?: Requester; tool?: string };
type Held = { domain: string; aggregateType: string; aggregateId: string; type: string; data: unknown; id: string };

/**
 * The approvals of an app's MCP tools (`ToolOptions.approval`), as a domain of their own
 * (default `mcp`): the aggregate `approval` (`Request`, `Approve`, `Decline`, `Finish`), the
 * read model `<domain>-approvals` (`GetApproval { id }`, `ListApprovals { state? }`) and the
 * reactor `<domain>-runner`, which carries out an approved command (with its own command ID, so
 * once) as the person who asked for it (their tenant, identity, account and session, as their
 * request named them: a middleware decides it as theirs, and refuses it if their session ended
 * meanwhile), and records how it went (the approver in `attributes["<domain>.approved_by"]`). The view keeps each tenant's approvals apart.
 * `Kernable.app` adds it when a tool asks for approval. The held command's data is kept in the
 * vault and erased once it is carried out or declined: the command itself then holds it. Your
 * middleware decides who may approve (`<domain>.Approve`), and the approver also needs
 * `<domain>.Finish`: the runner records how it went in their name.
 */
export function approvalsDomain(name = "mcp"): Domain {
  const d = domain(name);
  const subject = (_data: unknown, id: string) => `${name}-approval:${id}`;
  d.event("ApprovalRequested", 1).personal(["command"], subject);
  d.event("ApprovalGranted", 1).personal(["command"], subject);
  d.event("ApprovalClosed", 1).erases(subject);
  const approval = d.aggregate<ApprovalState>("approval", { state: "none" });
  approval.apply("ApprovalRequested", (s, data: { command: Held; as?: Requester; tool?: string }) => ({ state: "pending", command: data.command, as: data.as, tool: data.tool }));
  approval.apply("ApprovalGranted", (s) => ({ ...s, state: "granted" }));
  approval.apply("ApprovalDeclined", (s) => ({ ...s, state: "declined" }));
  approval.apply("ApprovalCarriedOut", (s) => ({ ...s, state: "done" }));
  approval.apply("ApprovalClosed", (s) => ({ state: s.state, as: s.as, tool: s.tool }));
  approval.command("Request", (s, data: { tool: string; reason: string; command: Held }, _cmd, ctx) => {
    if (s.state !== "none") throw new Rejected("this approval exists already", "approval_exists");
    const r = ctx.request;
    const as: Requester = { tenant: r.senderTenant || null, identity: r.senderIdentity || null, account: r.senderAccount || null, session: r.senderSession || null, ...(r.bypassAuthorization ? { bypass: true } : {}) };
    return [{ type: "ApprovalRequested", data: { tool: data.tool, reason: data.reason, command: data.command, by: r.senderIdentity ?? null, as } }];
  });
  approval.command("Approve", (s, data: { note?: string }, _cmd, ctx) => {
    if (s.state !== "pending") throw new Rejected(s.state === "none" ? "no such approval" : "this approval is decided already", s.state === "none" ? "not_found" : "decided");
    return [{ type: "ApprovalGranted", data: { by: ctx.request.senderIdentity ?? null, note: data?.note ?? null, command: s.command, requested_as: s.as ?? null, tool: s.tool ?? null } }];
  });
  approval.command("Decline", (s, data: { note?: string }, _cmd, ctx) => {
    if (s.state !== "pending") throw new Rejected(s.state === "none" ? "no such approval" : "this approval is decided already", s.state === "none" ? "not_found" : "decided");
    return [
      { type: "ApprovalDeclined", data: { by: ctx.request.senderIdentity ?? null, note: data?.note ?? null } },
      { type: "ApprovalClosed", data: {} },
    ];
  });
  approval.command("Finish", (s, data: { committed: boolean; code?: string; message?: string; position?: number }) => {
    if (s.state !== "granted") throw new Rejected("this approval is not granted", "not_granted");
    return [{ type: "ApprovalCarriedOut", data }, { type: "ApprovalClosed", data: {} }];
  });

  // Per tenant: `tenant|id`.
  const rows = new Map<string, ApprovalRow>();
  const keyOf = (tenant: string, id: string) => `${tenant}|${id}`;
  const view = d.readModel(`${name}-approvals`);
  view.on("ApprovalRequested", (data: { tool: string; reason: string; by: string | null }, evt) => {
    rows.set(keyOf(evt.tenant, evt.aggregateId), {
      id: evt.aggregateId, state: "pending", tool: data.tool, reason: data.reason, requested_by: data.by,
      requested_at: evt.createdAt.toISOString(), decided_by: null, note: null, result: null,
    });
  });
  const decide = (state: ApprovalRow["state"]) => (data: { by: string | null; note: string | null }, evt: { tenant: string; aggregateId: string }) => {
    const row = rows.get(keyOf(evt.tenant, evt.aggregateId));
    if (row) Object.assign(row, { state, decided_by: data.by, note: data.note });
  };
  view.on("ApprovalGranted", decide("approved"));
  view.on("ApprovalDeclined", decide("declined"));
  view.on("ApprovalCarriedOut", (data: { committed: boolean; code?: string; message?: string; position?: number }, evt) => {
    const row = rows.get(keyOf(evt.tenant, evt.aggregateId));
    if (row) Object.assign(row, { state: data.committed ? "carried_out" : "failed", result: data });
  });
  view.query("GetApproval", (data: { id: string }, qry) => rows.get(keyOf(qry.tenant, data?.id)) ?? null);
  view.query("ListApprovals", (data: { state?: string }, qry) =>
    [...rows.entries()].filter(([k, r]) => k.startsWith(`${qry.tenant}|`) && (!data?.state || r.state === data.state)).map(([, r]) => r));

  const runner = d.reactor(`${name}-runner`);
  runner.on("ApprovalGranted", async (data: { command: Held | null; by?: string | null; requested_as?: Requester | null; tool?: string | null }, evt, ctx) => {
    const held = data.command;
    if (!held) return; // erased before it ran: nothing left to do
    // As the person who asked for it (the agent worked for them); the approver is on record.
    const context = ctx.follow();
    const attributes: Record<string, string> = { ...context.attributes, [`${name}.approval`]: evt.aggregateId };
    if (data.by) attributes[`${name}.approved_by`] = data.by;
    if (data.tool) attributes["mcp.tool"] = data.tool;
    const as = data.requested_as;
    const sender: RequestContext = as
      ? { senderTenant: as.tenant ?? undefined, senderIdentity: as.identity ?? undefined, senderAccount: as.account ?? undefined, senderSession: as.session ?? undefined, onBehalfOf: undefined, bypassAuthorization: as.bypass || undefined }
      : {};
    let result: { committed: boolean; code?: string; message?: string; position?: number };
    try {
      const events = await ctx.submit({ ...held, context: { ...context, ...sender, attributes } });
      result = { committed: true, ...(events.length ? { position: events.at(-1)!.position } : {}) };
    } catch (err) {
      if (!(err instanceof Rejected)) throw err;
      result = { committed: false, code: err.code, message: err.message };
    }
    await ctx.submit({ domain: name, aggregateType: "approval", aggregateId: evt.aggregateId, type: "Finish", data: result, id: `${held.id}-finished` });
  });
  return d;
}

/**
 * A person approves a held tool call (`ToolOptions.approval`): the command then runs. `context`
 * names the person (`senderIdentity`); your middleware decides who may. Returns the outcome of
 * recording the approval (rejected `decided` if it was decided already).
 */
export function approve(kernable: Kernable, id: string, options: { note?: string; context?: RequestContext; domain?: string; tenant?: string } = {}): Promise<Outcome> {
  return kernable.submit({ domain: options.domain ?? "mcp", aggregateType: "approval", aggregateId: id, type: "Approve", data: { note: options.note }, ...(options.context ? { context: options.context } : {}), ...(options.tenant ? { tenant: options.tenant } : {}) });
}

/** A person declines a held tool call: it never runs. See `approve`. */
export function decline(kernable: Kernable, id: string, options: { note?: string; context?: RequestContext; domain?: string; tenant?: string } = {}): Promise<Outcome> {
  return kernable.submit({ domain: options.domain ?? "mcp", aggregateType: "approval", aggregateId: id, type: "Decline", data: { note: options.note }, ...(options.context ? { context: options.context } : {}), ...(options.tenant ? { tenant: options.tenant } : {}) });
}

// --- The kernel's events and process cases ---------------------------------------------------

/** An event as the `kernable` read model answers it: its vault fields `null`, named in `redacted`. */
export interface EventRow {
  position: number;
  type: string;
  aggregateType: string;
  aggregateId: string;
  data: unknown;
  redacted?: string[];
  at: string;
  /** Who sent the command that caused it (`senderIdentity`), if anyone. */
  by: string | null;
}

/** A process case as `GetCase` and `ListCases` answer it, from its events. */
export interface CaseRow {
  process: string;
  caseId: string;
  key: string;
  state: "running" | "incident" | "ended" | "cancelled";
  step: string | null;
  waitingUntil: string | null;
  incident: { code: string; message: string } | null;
  end: string | null;
  startedAt: string;
  endedAt: string | null;
  steps: { step: string; outcome: string; next: string | null; at: string }[];
}

const MAX_ROWS = 200;
const limitOf = (n: unknown) => (Number.isInteger(n) && (n as number) > 0 ? Math.min(n as number, MAX_ROWS) : 50);
const timeOf = (t: unknown) => (typeof t === "number" ? t : typeof t === "string" && t ? Date.parse(t) : undefined);

/**
 * The `kernable` read model: every event the app's key may read, in memory, with the vault's
 * values left out (`null`, named in `redacted`), answering `GetEvents` (one aggregate's history),
 * `FindEvents` (the tenant's events by type and time), `GetCase` and `ListCases` (process cases,
 * from their events). Each query is a query like any other: the kernel puts it through the
 * middleware, which decides per person (the kit: tenant, identity, permission; `GetEvents`
 * carries the aggregate as its target, so relations apply). Its tools come with MCP
 * (`AppOptions.mcp`); without a middleware they are offered only over stdio or on a loopback
 * address unless allowed (`allow: ["kernable"]`). It rebuilds from the first event on every
 * start.
 */
export function eventsDomain(area?: string): Domain {
  const d = domain("kernable");
  const events = new Map<number, EventRow & { tenant: string; domain: string }>();
  const byAggregate = new Map<string, number[]>();
  const byTenant = new Map<string, number[]>();
  const cases = new Map<string, Set<string>>(); // tenant|process -> case IDs
  const push = <K>(m: Map<K, number[]>, k: K, p: number) => (m.get(k) ?? m.set(k, []).get(k)!).push(p);
  const strip = ({ tenant: _t, domain: _d, ...row }: EventRow & { tenant: string; domain: string }): EventRow => row;
  const view = d.readModel("kernable-events");
  view.on(
    "*",
    (data: unknown, evt, ctx) => {
      const type = `${evt.domain}.${evt.type}`;
      const aggregateType = `${evt.domain}.${evt.aggregateType}`;
      events.set(evt.position, {
        position: evt.position, type, aggregateType, aggregateId: evt.aggregateId, data,
        ...(evt.redacted.length ? { redacted: evt.redacted } : {}),
        at: evt.createdAt.toISOString(), by: ctx.request.senderIdentity || null, tenant: evt.tenant, domain: evt.domain,
      });
      push(byAggregate, `${evt.tenant}|${aggregateType}|${evt.aggregateId}`, evt.position);
      push(byTenant, evt.tenant, evt.position);
      if (evt.domain === "process") {
        const key = `${evt.tenant}|${evt.aggregateType}`;
        (cases.get(key) ?? cases.set(key, new Set()).get(key)!).add(evt.aggregateId);
      }
    },
    { raw: true, vault: false },
  );
  view.query("GetEvents", (q: { aggregateType: string; aggregateId: string; after?: number; limit?: number }, qry) => {
    const after = q.after ?? 0;
    const all = (byAggregate.get(`${qry.tenant}|${q.aggregateType}|${q.aggregateId}`) ?? []).filter((p) => p > after);
    const page = all.slice(0, limitOf(q.limit)).map((p) => strip(events.get(p)!));
    return { events: page, ...(all.length > page.length ? { next: page.at(-1)!.position } : {}) };
  });
  view.query("FindEvents", (q: { type?: string; aggregateType?: string; since?: string | number; until?: string | number; before?: number; limit?: number }, qry) => {
    const since = timeOf(q.since);
    const until = timeOf(q.until);
    const limit = limitOf(q.limit);
    const found: EventRow[] = [];
    const positions = byTenant.get(qry.tenant) ?? [];
    let next: number | undefined;
    for (let i = positions.length - 1; i >= 0; i--) {
      const row = events.get(positions[i])!;
      if (q.before !== undefined && row.position >= q.before) continue;
      if (q.type && !(q.type === row.type || (q.type.endsWith(".*") && row.type.startsWith(q.type.slice(0, -1))))) continue;
      if (q.aggregateType && q.aggregateType !== row.aggregateType) continue;
      const at = Date.parse(row.at);
      if (since !== undefined && at < since) continue;
      if (until !== undefined && at > until) continue;
      if (found.length === limit) {
        next = found.at(-1)!.position;
        break;
      }
      found.push(strip(row));
    }
    return { events: found, ...(next !== undefined ? { next } : {}) };
  });
  const caseOf = (tenant: string, process: string, caseId: string): CaseRow | null => {
    const positions = byAggregate.get(`${tenant}|process.${process}|${caseId}`);
    if (!positions?.length) return null;
    const c: CaseRow = {
      process, caseId, key: "", state: "running", step: null, waitingUntil: null, incident: null, end: null,
      startedAt: events.get(positions[0])!.at, endedAt: null, steps: [],
    };
    for (const p of positions) {
      const e = events.get(p)!;
      const data = (e.data ?? {}) as Record<string, unknown>;
      switch (e.type) {
        case "process.ProcessStarted": c.key = String(data.key ?? ""); break;
        case "process.StepReached": Object.assign(c, { step: data.step ?? null, waitingUntil: null }); break;
        case "process.TimerSet": c.waitingUntil = typeof data.at === "number" ? new Date(data.at).toISOString() : null; break;
        case "process.StepCompleted":
          c.steps.push({ step: String(data.step), outcome: String(data.outcome ?? ""), next: (data.next as string) ?? null, at: e.at });
          break;
        case "process.IncidentRaised":
          Object.assign(c, { state: "incident", incident: { code: String(data.code ?? ""), message: String(data.message ?? "") } });
          break;
        case "process.IncidentResolved": Object.assign(c, { state: "running", incident: null }); break;
        case "process.CaseCancelled": Object.assign(c, { state: "cancelled", end: data.end ?? null }); break;
        case "process.ProcessEnded":
          Object.assign(c, { state: c.state === "cancelled" ? "cancelled" : "ended", end: data.end ?? c.end, endedAt: e.at, step: null, waitingUntil: null });
          break;
      }
    }
    return c;
  };
  view.query("GetCase", (q: { process: string; caseId: string }, qry) => {
    const c = caseOf(qry.tenant, q.process, q.caseId);
    if (!c) throw new Rejected(`No case ${q.caseId} of ${q.process}`, "not_found");
    return c;
  });
  view.query("ListCases", (q: { process: string; key?: string; state?: string; limit?: number }, qry) => {
    const ids = [...(cases.get(`${qry.tenant}|${q.process}`) ?? [])].reverse();
    const found: CaseRow[] = [];
    for (const id of ids) {
      const c = caseOf(qry.tenant, q.process, id)!;
      if ((q.key && c.key !== q.key) || (q.state && c.state !== q.state)) continue;
      found.push({ ...c, steps: [] });
      if (found.length === limitOf(q.limit)) break;
    }
    return { cases: found };
  });

  const qualifiedType = { type: "string", description: "Qualified: domain.type, e.g. shop.order" };
  const limit = { type: "integer", minimum: 1, maximum: MAX_ROWS, description: `At most this many (default 50, at most ${MAX_ROWS})` };
  const process = { type: "string", description: "The process, qualified: shop.fulfilment" };
  d.query("GetEvents").tool({
    area,
    description: "The history of one aggregate (an order, a customer, ...): its events in order, when, and who sent the command behind each. Personal data is left out. Page on with after: next.",
    input: { type: "object", properties: { aggregateType: qualifiedType, aggregateId: { type: "string" }, after: { type: "integer", minimum: 0 }, limit }, required: ["aggregateType", "aggregateId"], additionalProperties: false },
  });
  d.query("GetEvents").targetOf = { aggregateType: "", field: "aggregateId", typeField: "aggregateType" };
  d.query("FindEvents").tool({
    area,
    description: "Searches the tenant's events, newest first: by type (shop.OrderPlaced, or shop.* for a domain), by aggregate type, by time (ISO dates). Personal data is left out. Page on with before: next.",
    input: {
      type: "object",
      properties: { type: { type: "string" }, aggregateType: qualifiedType, since: { type: "string" }, until: { type: "string" }, before: { type: "integer", minimum: 0 }, limit },
      additionalProperties: false,
    },
  });
  d.query("GetCase").tool({
    area,
    description: "Where one business process case stands: its step, what it waits for (until when), an incident, the steps so far, and how it ended.",
    input: { type: "object", properties: { process, caseId: { type: "string", description: "The case's ID: o1#1" } }, required: ["process", "caseId"], additionalProperties: false },
  });
  d.query("ListCases").tool({
    area,
    description: "A business process's cases, newest first: by key (what a case is about, e.g. an order's ID) or state (running, incident, ended, cancelled).",
    input: {
      type: "object",
      properties: { process, key: { type: "string" }, state: { enum: ["running", "incident", "ended", "cancelled"] }, limit },
      required: ["process"],
      additionalProperties: false,
    },
  });
  return d;
}

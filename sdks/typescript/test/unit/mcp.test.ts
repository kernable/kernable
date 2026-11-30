// MCP without a kernel: the settings and KERNABLE_MCP, the tools a domain declares, input checks,
// command IDs for retried calls, and the protocol's answers that need no kernel.

import assert from "node:assert/strict";
import { test } from "node:test";

import { Command, McpServer, Query, checkSchema, domain, mcpSettings, toolsOf, type Kernable } from "../../src/index.ts";
import { commandIdOf } from "../../src/mcp.ts";

test("MCP is off unless the app or KERNABLE_MCP switches it on", () => {
  assert.equal(mcpSettings(undefined, undefined), undefined);
  assert.equal(mcpSettings({ enabled: false }, undefined), undefined);
  assert.deepEqual(mcpSettings({ enabled: true }, undefined), { transport: "http", host: "127.0.0.1", port: 7700, path: "/mcp", options: { enabled: true } });
  assert.equal(mcpSettings({ enabled: true }, "off"), undefined, "operations switch it off");
  assert.equal(mcpSettings(undefined, "stdio")?.transport, "stdio");
  assert.equal(mcpSettings(undefined, "http:7800")?.port, 7800);
  assert.deepEqual([mcpSettings(undefined, "http:0.0.0.0:7801")?.host, mcpSettings(undefined, "http:0.0.0.0:7801")?.port], ["0.0.0.0", 7801]);
  assert.equal(mcpSettings({ enabled: false, port: 9000 }, "on")?.port, 9000);
  assert.throws(() => mcpSettings(undefined, "yes"), /KERNABLE_MCP/);
  assert.throws(() => mcpSettings(undefined, "http:99999"), /port/);
});

function shop() {
  const d = domain("shop");
  const order = d.aggregate("order", {}).command("Place", () => [{ type: "Placed" }]).command("Cancel", () => []);
  d.command("Place").tool({
    description: "Places an order",
    input: { type: "object", properties: { sku: { type: "string" }, euros: { type: "number", minimum: 0 } }, required: ["sku", "euros"] },
    approval: (i: { euros: number }) => i.euros > 1000 && "over €1,000",
  });
  d.command("Cancel").tool({ description: "Cancels an order", once: "none", aggregateId: "id", destructive: true });
  d.readModel("orders").query("GetOrder", () => null);
  d.query("GetOrder").tool({ description: "An order", input: { type: "object", properties: { id: { type: "string" } } } });
  return { d, order };
}

test("only declared commands and queries become tools, with request_id for once: field", () => {
  const { d } = shop();
  const tools = toolsOf([d]);
  assert.deepEqual(tools.map((t) => [t.name, t.kind]), [["shop_Place", "command"], ["shop_Cancel", "command"], ["shop_GetOrder", "query"], ["mcp_approval", "approval"]]);
  const place = tools[0];
  assert.equal(place.aggregateType, "order");
  assert.deepEqual((place.inputSchema.required as string[]), ["sku", "euros", "request_id"]);
  assert.ok((place.inputSchema.properties as Record<string, unknown>).request_id);
  assert.equal(tools[1].annotations.destructiveHint, true);
  assert.equal(tools[1].inputSchema.required, undefined, "once: none adds nothing");
  assert.equal(tools[2].annotations.readOnlyHint, true);
});

test("a tool of an area is offered only when the app names its area", () => {
  const d = domain("crm");
  d.aggregate("contact", {}).command("Add", () => []).command("Merge", () => []);
  d.command("Add").tool({ description: "Adds a contact" });
  d.command("Merge").tool({ description: "Merges two contacts", area: "crm.admin" });
  assert.deepEqual(toolsOf([d]).map((t) => t.name), ["crm_Add"]);
  assert.deepEqual(toolsOf([d], "mcp", ["crm.admin"]).map((t) => t.name), ["crm_Add", "crm_Merge"]);
});

test("a tool needs a description, one aggregate and a unique, valid name", () => {
  const d = domain("shop");
  d.aggregate("a", {}).command("Do", () => []);
  d.aggregate("b", {}).command("Do", () => []);
  d.command("Do").tool({ description: "Does it" });
  assert.throws(() => toolsOf([d]), /several aggregates/);
  d.command("Do").tool({ description: "Does it", aggregate: "a" });
  assert.equal(toolsOf([d])[0].aggregateType, "a", "declared again: the same declaration");
  d.command("Nothing").tool({ description: "No handler" });
  assert.throws(() => toolsOf([d]), /no aggregate/);
  const e = domain("x");
  e.aggregate("a", {}).command("Do", () => []);
  e.command("Do").tool({ description: " " });
  assert.throws(() => toolsOf([e]), /description/);
  e.command("Do").tool({ description: "ok", name: "has space" });
  assert.throws(() => toolsOf([e]), /letters, digits/);
});

test("command and query classes declare their tool as a static", () => {
  class Register extends Command {
    static tool = { description: "Registers a supplier", input: { type: "object", properties: { name: { type: "string" } } } };
    name!: string;
  }
  class Suppliers extends Query<string[]> {
    static tool = { description: "Lists the suppliers" };
  }
  const d = domain("buying");
  d.aggregate("supplier", {}).command(Register, () => []);
  d.readModel("suppliers").query(Suppliers, () => []);
  assert.deepEqual(toolsOf([d]).map((t) => t.name), ["buying_Register", "buying_Suppliers"]);
});

test("input is checked against the schema's keywords", () => {
  const schema = {
    type: "object",
    properties: {
      sku: { type: "string", minLength: 2, pattern: "^[a-z-]+$" },
      qty: { type: "integer", minimum: 1, maximum: 10 },
      kind: { enum: ["steel", "wood"] },
      tags: { type: "array", items: { type: "string" }, maxItems: 2 },
    },
    required: ["sku", "qty"],
    additionalProperties: false,
  };
  assert.deepEqual(checkSchema({ sku: "ab", qty: 3, kind: "wood", tags: ["x"] }, schema), []);
  assert.deepEqual(checkSchema({ sku: "A", qty: 1.5, kind: "gold", tags: [1, "a", "b"], extra: true }, schema), [
    "input.sku: at least 2 characters",
    "input.sku: must match ^[a-z-]+$",
    "input.qty: must be integer",
    'input.kind: must be one of "steel", "wood"',
    "input.tags: at most 2 items",
    "input.tags[0]: must be string",
    "input.extra: not expected",
  ]);
  assert.deepEqual(checkSchema({}, schema), ["input.sku: required", "input.qty: required"]);
  assert.deepEqual(checkSchema([], schema), ["input: must be object"]);
});

test("a retried call is the same command: by request_id, or by its arguments on the same day", () => {
  const { d } = shop();
  const [place, cancel] = toolsOf([d]);
  // The same IDs in every SDK (their tests hold them too), so an app may move between languages.
  assert.equal(commandIdOf(place, { sku: "a", request_id: "r1" }), "mcp-54407fa335688aaa4dadcd6f679e5902");
  const fixture = { sku: "ä", qty: 2, euros: 7.5, tags: ["x", null], nested: { b: 1, a: 2 }, request_id: "ignored" };
  assert.equal(commandIdOf({ ...place, once: "args" }, fixture, Date.UTC(2026, 10, 30, 8)), "mcp-855c3801138b4bec94e33c54c906266c");
  assert.equal(commandIdOf(place, { sku: "a", request_id: "r1" }), commandIdOf(place, { sku: "b", request_id: "r1" }));
  assert.notEqual(commandIdOf(place, { request_id: "r1" }), commandIdOf(place, { request_id: "r2" }));
  const byArgs = { ...place, once: "args" as const };
  const day = Date.UTC(2026, 10, 30, 8);
  assert.equal(commandIdOf(byArgs, { a: 1, b: [1, 2] }, day), commandIdOf(byArgs, { b: [1, 2], a: 1 }, day + 3_600_000), "key order does not count");
  assert.notEqual(commandIdOf(byArgs, { a: 1 }, day), commandIdOf(byArgs, { a: 1 }, day + 86_400_000), "another day");
  assert.notEqual(commandIdOf(cancel, {}), commandIdOf(cancel, {}), "once: none");
});

test("the protocol: initialize, ping, tools/list, unknown methods and tools, notifications", async () => {
  const { d } = shop();
  const server = new McpServer({} as Kernable, mcpSettings({ enabled: true, instructions: "Buy carefully" }, undefined)!, toolsOf([d]), "shop", "1.2.0");
  const caller = { context: {} };
  const init = await server.handle({ jsonrpc: "2.0", id: 1, method: "initialize", params: { protocolVersion: "2025-06-18", clientInfo: { name: "claude", version: "1" } } }, caller);
  assert.deepEqual(init?.result, {
    protocolVersion: "2025-06-18",
    capabilities: { tools: { listChanged: false } },
    serverInfo: { name: "shop", version: "1.2.0" },
    instructions: "Buy carefully",
  });
  const newer = await server.handle({ jsonrpc: "2.0", id: 2, method: "initialize", params: { protocolVersion: "2099-01-01" } }, { context: {} });
  assert.equal((newer?.result as { protocolVersion: string }).protocolVersion, "2025-11-25", "an unknown version: our newest");
  assert.deepEqual((await server.handle({ jsonrpc: "2.0", id: 3, method: "ping" }, caller))?.result, {});
  const list = (await server.handle({ jsonrpc: "2.0", id: 4, method: "tools/list" }, caller))?.result as { tools: { name: string }[] };
  assert.equal(list.tools.length, 4);
  assert.equal((await server.handle({ jsonrpc: "2.0", id: 5, method: "nope" }, caller))?.error?.code, -32601);
  assert.equal((await server.handle({ jsonrpc: "2.0", id: 6, method: "tools/call", params: { name: "nope" } }, caller))?.error?.code, -32602);
  assert.equal(await server.handle({ jsonrpc: "2.0", method: "notifications/initialized" }, caller), undefined);
  const bad = (await server.handle({ jsonrpc: "2.0", id: 7, method: "tools/call", params: { name: "shop_Place", arguments: { sku: 1 } } }, caller))?.result as { isError: boolean; content: { text: string }[] };
  assert.equal(bad.isError, true);
  assert.match(bad.content[0].text, /^invalid_input: input.euros: required; input.request_id: required; input.sku: must be string$/);
});

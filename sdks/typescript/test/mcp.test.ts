// MCP against a real kernel, over HTTP: an agent orders material. Within the limit the order is
// placed at once and recorded with the person and the client; a retried call is one order; over
// the hard limit the command refuses; above the approval limit it waits for a person, then runs
// once; sign-in and origins are enforced.

import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { createInterface } from "node:readline";
import { test } from "node:test";
import { fileURLToPath } from "node:url";

import { Kernable, Rejected, approve, decline, domain } from "../src/index.ts";
import { TestKernel, freePort } from "./kernel.ts";

function buying() {
  const shop = domain("shop");
  const orders = new Map<string, { sku: string; euros: number; by?: string; client?: string; approvedBy?: string }>();
  shop.aggregate("order", { placed: false }).command("Place", (s, data: { sku: string; qty: number; euros: number }) => {
    if (s.placed) throw new Rejected("placed already", "placed");
    if (data.euros > 5000) throw new Rejected("orders over €5,000 are not allowed", "limit_exceeded");
    return [{ type: "OrderPlaced", data }];
  });
  shop.command("Place").tool({
    description: "Orders material from the supplier. Up to €1,000 at once, up to €5,000 with a person's approval.",
    input: {
      type: "object",
      properties: { sku: { type: "string" }, qty: { type: "integer", minimum: 1 }, euros: { type: "number", minimum: 0 } },
      required: ["sku", "qty", "euros"],
      additionalProperties: false,
    },
    // Held only where a person may say yes: above €5,000 the command refuses anyway.
    approval: (i: { euros: number }) => i.euros > 1000 && i.euros <= 5000 && "orders over €1,000 need a person's approval",
  });
  shop.readModel("orders")
    .on("OrderPlaced", (data: { sku: string; euros: number }, evt, ctx) => {
      const approvedBy = ctx.request.attributes?.["mcp.approved_by"];
      orders.set(evt.aggregateId, { ...data, by: ctx.request.senderIdentity, client: ctx.request.attributes?.["mcp.client"], ...(approvedBy ? { approvedBy } : {}) });
    })
    .query("ListOrders", () => ({ orders: [...orders.entries()].map(([id, o]) => ({ id, ...o })) }));
  shop.query("ListOrders").tool({ description: "The orders placed so far" });
  return shop;
}

async function rpc(url: string, body: unknown, headers: Record<string, string> = {}) {
  const res = await fetch(url, { method: "POST", headers: { "content-type": "application/json", accept: "application/json, text/event-stream", ...headers }, body: JSON.stringify(body) });
  const text = await res.text();
  return { status: res.status, headers: res.headers, body: text ? JSON.parse(text) : undefined };
}

test("an agent orders over MCP: recorded, once, refused over the limit, approved by a person", async () => {
  const kernel = new TestKernel(["shop.*", "mcp.*"]);
  await kernel.start();
  const kernable = new Kernable({ url: kernel.url, key: kernel.appKey });
  const port = await freePort();
  const app = kernable.app({
    service: "shop",
    domains: [buying()],
    mcp: {
      enabled: true,
      port,
      instructions: "Order only what the stock needs.",
      authenticate: (req) => (req.headers.authorization === "Bearer alice" ? { senderIdentity: "alice" } : undefined),
    },
  });
  const running = app.run();
  const url = `http://127.0.0.1:${port}/mcp`;
  const as = { authorization: "Bearer alice" };
  let n = 0;
  const call = async (name: string, args: unknown, session: string) =>
    (await rpc(url, { jsonrpc: "2.0", id: ++n, method: "tools/call", params: { name, arguments: args } }, { ...as, "mcp-session-id": session, "mcp-protocol-version": "2025-06-18" })).body.result;
  try {
    await app.ready;
    assert.equal(app.mcp?.where, url);

    // Signed in or refused; a browser only from an allowed origin; only POST.
    assert.equal((await rpc(url, { jsonrpc: "2.0", id: 0, method: "ping" })).status, 401);
    assert.equal((await rpc(url, { jsonrpc: "2.0", id: 0, method: "ping" }, { ...as, origin: "https://evil.example" })).status, 403);
    assert.equal((await fetch(url)).status, 405);
    assert.equal((await rpc(url, { jsonrpc: "2.0", id: 0, method: "ping" }, { ...as, "mcp-protocol-version": "1999-01-01" })).status, 400);

    const init = await rpc(url, { jsonrpc: "2.0", id: ++n, method: "initialize", params: { protocolVersion: "2025-06-18", capabilities: {}, clientInfo: { name: "claude-desktop", version: "1.0" } } }, as);
    assert.equal(init.status, 200);
    assert.equal(init.body.result.protocolVersion, "2025-06-18");
    assert.equal(init.body.result.instructions, "Order only what the stock needs.");
    const session = init.headers.get("mcp-session-id")!;
    assert.ok(session);
    assert.equal((await rpc(url, { jsonrpc: "2.0", method: "notifications/initialized" }, { ...as, "mcp-session-id": session })).status, 202);

    const list = await rpc(url, { jsonrpc: "2.0", id: ++n, method: "tools/list" }, { ...as, "mcp-session-id": session });
    assert.deepEqual(list.body.result.tools.map((t: { name: string }) => t.name), [
      "shop_Place", "shop_ListOrders", "kernable_GetEvents", "kernable_FindEvents", "kernable_GetCase", "kernable_ListCases", "mcp_approval",
    ]);

    // Within the limit: placed at once, with its events; the person and the client recorded.
    const placed = await call("shop_Place", { sku: "steel-4mm", qty: 20, euros: 750, request_id: "r1" }, session);
    assert.equal(placed.isError, undefined, JSON.stringify(placed));
    assert.equal(placed.structuredContent.committed, true);
    assert.equal(placed.structuredContent.events[0].type, "OrderPlaced");
    assert.deepEqual(placed.structuredContent.events[0].data, { sku: "steel-4mm", qty: 20, euros: 750 });
    // Retried with the same request_id (a timeout, say): the same order, not a second one.
    const again = await call("shop_Place", { sku: "steel-4mm", qty: 20, euros: 750, request_id: "r1" }, session);
    assert.deepEqual(again.structuredContent, placed.structuredContent);
    let listed = (await call("shop_ListOrders", {}, session)).structuredContent.orders;
    assert.equal(listed.length, 1);
    assert.equal(listed[0].by, "alice");
    assert.equal(listed[0].client, "claude-desktop 1.0");

    // Wrong input and the hard limit: clear refusals the model can act on.
    const wrong = await call("shop_Place", { sku: "x", qty: 0, euros: 10, request_id: "r2" }, session);
    assert.equal(wrong.isError, true);
    assert.equal(wrong.content[0].text, "invalid_input: input.qty: at least 1");
    const over = await call("shop_Place", { sku: "crane", qty: 1, euros: 6000, request_id: "r3" }, session);
    assert.equal(over.isError, true);
    assert.equal(over.content[0].text, "limit_exceeded: orders over €5,000 are not allowed");

    // Above €1,000: held for a person. The model gets an ID and asks how it stands.
    const held = await call("shop_Place", { sku: "copper", qty: 5, euros: 2500, request_id: "r4" }, session);
    assert.equal(held.isError, undefined, JSON.stringify(held));
    assert.equal(held.structuredContent.state, "pending");
    const id = held.structuredContent.approval_id as string;
    assert.match(held.content[0].text, /A person has to approve it/);
    assert.deepEqual((await call("shop_Place", { sku: "copper", qty: 5, euros: 2500, request_id: "r4" }, session)).structuredContent, held.structuredContent, "retried: the same approval");
    const pending = (await call("mcp_approval", { approval_id: id }, session)).structuredContent;
    assert.equal(pending.state, "pending");
    assert.equal(pending.requested_by, "alice");
    assert.equal((await kernable.query<unknown[]>({ domain: "mcp", type: "ListApprovals", data: { state: "pending" } })).length, 1);
    // Another tenant sees none of them.
    assert.equal((await kernable.query<unknown[]>({ domain: "mcp", type: "ListApprovals", data: {}, tenant: "other" })).length, 0);
    assert.equal(await kernable.query({ domain: "mcp", type: "GetApproval", data: { id }, tenant: "other" }), null);

    // A person approves: the order is placed once, and the approval says how it went.
    assert.ok((await approve(kernable, id, { note: "ok for the copper", context: { senderIdentity: "bob" } })).committed);
    let status: { state: string; decided_by: string; note: string; result: { committed: boolean } } | undefined;
    for (let i = 0; i < 100; i++) {
      status = (await call("mcp_approval", { approval_id: id }, session)).structuredContent;
      if (status?.state === "carried_out" || status?.state === "failed") break;
      await new Promise((r) => setTimeout(r, 50));
    }
    assert.equal(status?.state, "carried_out", JSON.stringify(status));
    assert.equal(status?.decided_by, "bob");
    assert.equal(status?.note, "ok for the copper");
    listed = (await call("shop_ListOrders", {}, session)).structuredContent.orders;
    assert.deepEqual(listed.map((o: { sku: string }) => o.sku), ["steel-4mm", "copper"]);
    // Placed as the person the agent worked for; the approver on record.
    assert.equal(listed[1].by, "alice");
    assert.equal(listed[1].approvedBy, "bob");
    assert.equal((await approve(kernable, id, { context: { senderIdentity: "bob" } })).committed, false, "decided already");

    // Declined: never placed.
    const other = (await call("shop_Place", { sku: "gold", qty: 1, euros: 4000, request_id: "r5" }, session)).structuredContent.approval_id;
    assert.ok((await decline(kernable, other, { note: "too dear", context: { senderIdentity: "bob" } })).committed);
    const declined = (await call("mcp_approval", { approval_id: other }, session)).structuredContent;
    assert.equal(declined.state, "declined");
    assert.equal((await call("shop_ListOrders", {}, session)).structuredContent.orders.length, 2);
    assert.equal((await call("mcp_approval", { approval_id: "a-none" }, session)).isError, true);
  } finally {
    app.stop();
    await Promise.allSettled([running]);
    kernable.close();
    await kernel.dispose();
  }
});

test("over stdio: the agent starts the app, talks JSON lines, and the app ends with its input", async () => {
  const kernel = new TestKernel(["notes.*"]);
  await kernel.start();
  const child = spawn(process.execPath, [fileURLToPath(new URL("./mcp-stdio-app.ts", import.meta.url))], {
    env: { ...process.env, KERNABLE_MCP: "stdio", KERNABLE_URL: kernel.url, KERNABLE_KEY: kernel.appKey, KERNABLE_LOG: "warn" },
    stdio: ["pipe", "pipe", "inherit"],
  });
  const lines = createInterface({ input: child.stdout! });
  const replies: Record<string, unknown>[] = [];
  const waiting: ((r: Record<string, unknown>) => void)[] = [];
  lines.on("line", (line) => {
    const reply = JSON.parse(line); // anything but JSON on stdout would break the agent
    const w = waiting.shift();
    if (w) w(reply);
    else replies.push(reply);
  });
  const ask = (message: unknown) => {
    child.stdin!.write(`${JSON.stringify(message)}\n`);
    return new Promise<Record<string, any>>((resolve) => (replies.length ? resolve(replies.shift()!) : waiting.push(resolve)));
  };
  try {
    const init = await ask({ jsonrpc: "2.0", id: 1, method: "initialize", params: { protocolVersion: "2025-11-25", clientInfo: { name: "cli" } } });
    assert.equal(init.result.serverInfo.name, "notes");
    child.stdin!.write(`${JSON.stringify({ jsonrpc: "2.0", method: "notifications/initialized" })}\n`);
    const write = (id: number) => ask({ jsonrpc: "2.0", id, method: "tools/call", params: { name: "notes_Write", arguments: { text: "call the supplier" } } });
    const first = await write(2);
    assert.equal(first.result.structuredContent.committed, true, JSON.stringify(first));
    const second = await write(3);
    assert.deepEqual(second.result.structuredContent, first.result.structuredContent, "once: args: the same note");
    const [committed] = (first.result.structuredContent.events as { aggregateId: string }[]);
    assert.match(committed.aggregateId, /^note-[0-9a-f]{16}$/, "a new aggregate, named after the command");
  } finally {
    child.stdin!.end();
    const [code] = await once(child, "exit");
    assert.equal(code, 0, "the app ends once the agent's input ends");
    await kernel.dispose();
  }
});

test("the kernel's events and process cases, as tools: one aggregate's history, a search, a case, vault fields left out", async () => {
  const kernel = new TestKernel(["shop.*", "mcp.*"], [], { processes: true });
  await kernel.start();
  const kernable = new Kernable({ url: kernel.url, key: kernel.appKey });
  const shop = domain("shop");
  shop.event("CustomerRegistered", 1).personal(["email"], (_d, id) => id);
  shop.aggregate("customer", {}).command("Register", (_s, data: { email: string }) => [{ type: "CustomerRegistered", data }]);
  shop.aggregate("order", { placed: false })
    .apply("OrderPlaced", (s) => { s.placed = true; })
    .command("Place", (_s, data: { customerId: string }) => [{ type: "OrderPlaced", data }])
    .command("Confirm", () => [{ type: "OrderConfirmed" }]);
  shop.process("fulfilment")
    .start("OrderPlaced", { key: "aggregateId", data: { orderId: "aggregateId" } })
    .command("confirm", "order.Confirm", { aggregate: "case.orderId" })
    .end("done");
  const port = await freePort();
  const app = kernable.app({ service: "shop", domains: [shop], mcp: { enabled: true, port, context: { senderIdentity: "ann" } } });
  const running = app.run();
  const url = `http://127.0.0.1:${port}/mcp`;
  let n = 0;
  const call = async (name: string, args: unknown) =>
    (await rpc(url, { jsonrpc: "2.0", id: ++n, method: "tools/call", params: { name, arguments: args } })).body.result;
  try {
    await app.ready;
    const as = { context: { senderIdentity: "ann" } };
    await kernable.submit({ domain: "shop", aggregateType: "customer", aggregateId: "c1", type: "Register", data: { email: "ann@example.com" }, ...as });
    await kernable.submit({ domain: "shop", aggregateType: "order", aggregateId: "o1", type: "Place", data: { customerId: "c1" }, ...as });
    // One aggregate's history, in order, with who sent each command.
    let history: { events: { type: string; by: string | null }[] } = { events: [] };
    for (let i = 0; i < 100 && history.events.length < 2; i++) {
      history = (await call("kernable_GetEvents", { aggregateType: "shop.order", aggregateId: "o1" })).structuredContent;
      if (history.events.length < 2) await new Promise((r) => setTimeout(r, 50));
    }
    assert.deepEqual(history.events.map((e) => e.type), ["shop.OrderPlaced", "shop.OrderConfirmed"]);
    assert.equal(history.events[0].by, "ann");
    // Personal data never reaches the model, though the app's key may read the vault.
    const found = (await call("kernable_FindEvents", { type: "shop.CustomerRegistered" })).structuredContent.events;
    assert.equal(found.length, 1);
    assert.deepEqual(found[0].data, { email: null });
    assert.deepEqual(found[0].redacted, ["email"]);
    assert.equal((await call("kernable_FindEvents", { type: "shop.*", limit: 1 })).structuredContent.events.length, 1);
    // The process case: where it stands and how it went.
    let cases: { caseId: string; state: string; key: string }[] = [];
    for (let i = 0; i < 100 && cases[0]?.state !== "ended"; i++) {
      cases = (await call("kernable_ListCases", { process: "shop.fulfilment", key: "o1" })).structuredContent.cases;
      if (cases[0]?.state !== "ended") await new Promise((r) => setTimeout(r, 50));
    }
    assert.equal(cases[0].state, "ended", JSON.stringify(cases));
    const c = (await call("kernable_GetCase", { process: "shop.fulfilment", caseId: cases[0].caseId })).structuredContent;
    assert.equal(c.key, "o1");
    assert.equal(c.end, "done");
    assert.deepEqual(c.steps.map((s: { step: string; outcome: string }) => `${s.step}:${s.outcome}`), ["confirm:committed"]);
    const missing = await call("kernable_GetCase", { process: "shop.fulfilment", caseId: "nope" });
    assert.equal(missing.isError, true);
  } finally {
    app.stop();
    await Promise.allSettled([running]);
    kernable.close();
    await kernel.dispose();
  }
});

// Part 11: an AI agent orders for customer c1 over MCP, and c1 approves what needs approval.
// What the agent sends is what any MCP client sends; here it is fetch, so you see it.
import { Kernable, approve } from "@kernable/sdk";

const kernable = new Kernable();
const MCP = process.env.MCP_URL ?? "http://127.0.0.1:7700/mcp";
await kernable.submit({ domain: "shop", aggregateType: "customer", aggregateId: "c1", type: "Register",
  data: { email: "ann@example.com", name: "Ann" }, context: { senderIdentity: "c1" } });

// #region agent
// The agent works for c1: its requests carry c1's token.
let id = 0;
const mcp = async (method: string, params: object, customer = "c1") => {
  const res = await fetch(MCP, {
    method: "POST",
    headers: { "content-type": "application/json", authorization: `Bearer ${customer}` },
    body: JSON.stringify({ jsonrpc: "2.0", id: ++id, method, params }),
  });
  return (await res.json()).result;
};
const call = async (name: string, args: object, customer?: string) => {
  const result = await mcp("tools/call", { name, arguments: args }, customer);
  return result.isError ? result.content[0].text : result.structuredContent;
};

await mcp("initialize", { protocolVersion: "2025-11-25", capabilities: {}, clientInfo: { name: "tutorial-agent", version: "1" } });
const { tools } = await mcp("tools/list", {});
console.log("tools:", tools.map((t: { name: string }) => t.name).join(", "));

const placed = await call("shop_Place", { customerId: "c1", request_id: "r1" });
const orderId = placed.events[0].aggregateId;
console.log("placed", orderId);
console.log("apples:", (await call("shop_AddItem", { orderId, sku: "apple", qty: 2, request_id: "r2" })).committed);
// Retried after a timeout, with the same request_id: still two apples, not four.
await call("shop_AddItem", { orderId, sku: "apple", qty: 2, request_id: "r2" });
const pears = await call("shop_AddItem", { orderId, sku: "pear", qty: 12, request_id: "r3" });
console.log("pears:", pears.state, `(${pears.reason})`);
console.log("wrong input:", await call("shop_AddItem", { orderId, sku: "plum", qty: 0, request_id: "r4" }));
console.log("for c2:", await call("shop_AddItem", { orderId, sku: "fig", qty: 1, request_id: "r5" }, "c2"));
// #endregion agent

// #region approve
// c1 approves in the shop's own app; the held command then runs, once.
await approve(kernable, pears.approval_id, { note: "yes, 12", context: { senderIdentity: "c1" } });
let status;
do {
  status = await call("mcp_approval", { approval_id: pears.approval_id });
} while (status.state === "approved");
console.log("pears:", status.state, "by", status.decided_by);
console.log(await call("shop_GetOrder", { id: orderId }));
// #endregion approve
kernable.close();

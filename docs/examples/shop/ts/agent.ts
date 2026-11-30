// Part 11: the shop's orders as tools for AI agents (MCP). It only offers them: the worker runs
// the commands, the read models answer the query.
import { Kernable, domain } from "@kernable/sdk";

// #region tools
// The same domain by name, with what an agent may call and how it is described to the model.
const shop = domain("shop");
const orderId = { type: "string", description: "The order's ID (the aggregateId Place answered)" };
shop.command("Place").tool({
  description: "Opens a new, empty order for the customer. Its ID is the aggregateId in the answer.",
  aggregate: "order",
  input: { type: "object", properties: { customerId: { type: "string" } }, required: ["customerId"], additionalProperties: false },
});
shop.command("AddItem").tool({
  description: "Adds an item to a draft order. More than 10 of one item need the customer's approval.",
  aggregate: "order",
  aggregateId: "orderId",
  input: {
    type: "object",
    properties: { orderId, sku: { type: "string" }, qty: { type: "integer", minimum: 1 } },
    required: ["orderId", "sku", "qty"],
    additionalProperties: false,
  },
  approval: (i: { qty: number }) => i.qty > 10 && "more than 10 of one item need the customer's approval",
});
shop.command("Submit").tool({
  description: "Submits a draft order with at least one item.",
  aggregate: "order",
  aggregateId: "orderId",
  input: { type: "object", properties: { orderId }, required: ["orderId"], additionalProperties: false },
});
shop.query("GetOrder").tool({
  description: "An order: its customer, status and items.",
  input: { type: "object", properties: { id: orderId }, required: ["id"], additionalProperties: false },
});
// #endregion tools

// #region serve
// The person the agent works for, from its request: here a bearer token that is the customer's
// ID. Use your real sign-in instead.
const kernable = new Kernable();
await kernable.app({
  service: "shop-agent",
  domains: [shop],
  mcp: {
    enabled: true,
    authenticate: (req) => {
      const customer = req.headers.authorization?.replace(/^Bearer /, "");
      return customer ? { senderIdentity: customer } : undefined;
    },
  },
}).run();
// #endregion serve

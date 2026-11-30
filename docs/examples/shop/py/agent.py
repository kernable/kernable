"""Part 11: the shop's orders as tools for AI agents (MCP). It only offers them: the worker runs
the commands, the read models answer the query."""

from kernable import Kernable, Mcp, RequestContext, domain

# region tools
# The same domain by name, with what an agent may call and how it is described to the model.
shop = domain("shop")
order_id = {"type": "string", "description": "The order's ID (the aggregateId Place answered)"}
shop.command("Place").tool(
    "Opens a new, empty order for the customer. Its ID is the aggregateId in the answer.",
    aggregate="order",
    input={"type": "object", "properties": {"customerId": {"type": "string"}}, "required": ["customerId"], "additionalProperties": False},
)
shop.command("AddItem").tool(
    "Adds an item to a draft order. More than 10 of one item need the customer's approval.",
    aggregate="order",
    aggregate_id="orderId",
    input={
        "type": "object",
        "properties": {"orderId": order_id, "sku": {"type": "string"}, "qty": {"type": "integer", "minimum": 1}},
        "required": ["orderId", "sku", "qty"],
        "additionalProperties": False,
    },
    approval=lambda i: i["qty"] > 10 and "more than 10 of one item need the customer's approval",
)
shop.command("Submit").tool(
    "Submits a draft order with at least one item.",
    aggregate="order",
    aggregate_id="orderId",
    input={"type": "object", "properties": {"orderId": order_id}, "required": ["orderId"], "additionalProperties": False},
)
shop.query("GetOrder").tool(
    "An order: its customer, status and items.",
    input={"type": "object", "properties": {"id": order_id}, "required": ["id"], "additionalProperties": False},
)
# endregion tools


# region serve
# The person the agent works for, from its request: here a bearer token that is the customer's
# ID. Use your real sign-in instead.
def who(request):
    customer = (request.headers.get("authorization") or "").removeprefix("Bearer ")
    return RequestContext(sender_identity=customer) if customer else None


k = Kernable()
k.app(service="shop-agent", domains=[shop], mcp=Mcp(enabled=True, authenticate=who)).run()
# endregion serve

//! Part 11: the shop's orders as tools for AI agents (MCP). It only offers them: the worker runs
//! the commands, the read models answer the query.
use kernable::{App, BoxError, Kernable, Mcp, Options, RequestContext, Tool, domain};
use serde_json::json;

#[tokio::main]
async fn main() -> Result<(), BoxError> {
    // #region tools
    // The same domain by name, with what an agent may call and how it is described to the model.
    let shop = domain("shop");
    let order_id = json!({ "type": "string", "description": "The order's ID (the aggregateId Place answered)" });
    shop.command("Place").tool(
        Tool::new(
            "Opens a new, empty order for the customer. Its ID is the aggregateId in the answer.",
        )
        .aggregate("order")
        .input(
            json!({ "type": "object", "properties": { "customerId": { "type": "string" } },
                           "required": ["customerId"], "additionalProperties": false }),
        ),
    );
    shop.command("AddItem").tool(
        Tool::new("Adds an item to a draft order. More than 10 of one item need the customer's approval.")
            .aggregate("order")
            .aggregate_id_field("orderId")
            .input(json!({ "type": "object",
                           "properties": { "orderId": order_id, "sku": { "type": "string" }, "qty": { "type": "integer", "minimum": 1 } },
                           "required": ["orderId", "sku", "qty"], "additionalProperties": false }))
            .approval(|i| {
                (i["qty"].as_f64() > Some(10.0))
                    .then(|| "more than 10 of one item need the customer's approval".to_owned())
            }),
    );
    shop.command("Submit").tool(
        Tool::new("Submits a draft order with at least one item.")
            .aggregate("order")
            .aggregate_id_field("orderId")
            .input(
                json!({ "type": "object", "properties": { "orderId": order_id },
                           "required": ["orderId"], "additionalProperties": false }),
            ),
    );
    shop.query("GetOrder").tool(
        Tool::new("An order: its customer, status and items.").input(json!({ "type": "object",
            "properties": { "id": order_id }, "required": ["id"], "additionalProperties": false })),
    );
    // #endregion tools

    // #region serve
    // The person the agent works for, from its request: here a bearer token that is the
    // customer's ID. Use your real sign-in instead.
    let kernable = Kernable::new(Options::default())?;
    let mcp = Mcp::new().enabled(true).authenticate(|request| {
        let customer = request
            .headers
            .get("authorization")?
            .strip_prefix("Bearer ")?;
        Some(RequestContext {
            sender_identity: customer.to_owned(),
            ..RequestContext::default()
        })
    });
    let app = kernable.app(App::new().service("shop-agent").domain(&shop).mcp(mcp))?;
    app.run().await?;
    // #endregion serve
    Ok(())
}

//! MCP: the settings and KERNABLE_MCP, the tools a domain declares, input checks, command IDs
//! for retried calls (the same as in the other SDKs), the protocol; then against a real kernel an
//! agent orders over HTTP (recorded, once, refused over the limit, approved by a person), and an
//! agent starts the app over stdio. Ported from the TypeScript SDK's tests.

mod common;

use std::{
    collections::BTreeMap,
    io::{BufRead, BufReader, Write},
    process::{Command, Stdio},
    sync::{Arc, Mutex},
    time::Duration,
};

use common::TestKernel;
use kernable::{
    App, ApprovalOptions, Domain, Mcp, McpCaller, McpServer, NewEvent, Once, Query, Rejected,
    RequestContext, Tool, approve, check_schema, decline, domain,
    process::{Send, Start},
    tools_of,
};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[test]
fn mcp_is_off_unless_the_app_or_kernable_mcp_switches_it_on() {
    assert!(Mcp::new().settings(None).unwrap().is_none());
    let on = Mcp::new().enabled(true).settings(None).unwrap().unwrap();
    assert_eq!(on.tools_where(), "http://127.0.0.1:7700/mcp");
    assert!(
        Mcp::new()
            .enabled(true)
            .settings(Some("off"))
            .unwrap()
            .is_none(),
        "operations switch it off"
    );
    assert_eq!(
        Mcp::new()
            .settings(Some("stdio"))
            .unwrap()
            .unwrap()
            .tools_where(),
        "stdio"
    );
    assert_eq!(
        Mcp::new()
            .settings(Some("http:7800"))
            .unwrap()
            .unwrap()
            .tools_where(),
        "http://127.0.0.1:7800/mcp"
    );
    assert_eq!(
        Mcp::new()
            .settings(Some("http:0.0.0.0:7801"))
            .unwrap()
            .unwrap()
            .tools_where(),
        "http://0.0.0.0:7801/mcp"
    );
    assert_eq!(
        Mcp::new()
            .port(9000)
            .settings(Some("on"))
            .unwrap()
            .unwrap()
            .tools_where(),
        "http://127.0.0.1:9000/mcp"
    );
    assert!(
        Mcp::new()
            .settings(Some("yes"))
            .err()
            .unwrap()
            .to_string()
            .contains("KERNABLE_MCP")
    );
    assert!(
        Mcp::new()
            .settings(Some("http:99999"))
            .err()
            .unwrap()
            .to_string()
            .contains("port")
    );
}

/// Where settings would serve, through a server without tools.
trait Where {
    fn tools_where(&self) -> String;
}

impl Where for Mcp {
    fn tools_where(&self) -> String {
        McpServer::new(None, self.clone(), vec![], "x", "0").where_()
    }
}

fn shop() -> Domain {
    let d = domain("shop");
    let order = d.aggregate("order", json!({}));
    order.command("Place", |_, _: Value, _, _| Ok(vec![]));
    order.command("Cancel", |_, _: Value, _, _| Ok(vec![]));
    d.command("Place").tool(
        Tool::new("Places an order")
            .input(json!({ "type": "object", "properties": { "sku": { "type": "string" }, "euros": { "type": "number", "minimum": 0 } }, "required": ["sku", "euros"] }))
            .approval(|i| (i["euros"].as_f64() > Some(1000.0)).then(|| "over €1,000".to_owned())),
    );
    d.command("Cancel").tool(
        Tool::new("Cancels an order")
            .once(Once::None)
            .aggregate_id_field("id")
            .destructive(),
    );
    d.read_model("orders")
        .query("GetOrder", |_: Value, _, _| async { Ok(Value::Null) });
    d.query("GetOrder").tool(
        Tool::new("An order")
            .input(json!({ "type": "object", "properties": { "id": { "type": "string" } } })),
    );
    d
}

#[test]
fn only_declared_commands_and_queries_become_tools_with_request_id_for_once_field() {
    let tools = tools_of(&[shop()], "mcp", &[]).unwrap();
    let names: Vec<(&str, &str)> = tools.iter().map(|t| (t.name.as_str(), t.kind)).collect();
    assert_eq!(
        names,
        [
            ("shop_Place", "command"),
            ("shop_Cancel", "command"),
            ("shop_GetOrder", "query"),
            ("mcp_approval", "approval")
        ]
    );
    let place = &tools[0];
    assert_eq!(place.aggregate_type.as_deref(), Some("order"));
    assert_eq!(
        place.input_schema["required"],
        json!(["sku", "euros", "request_id"])
    );
    assert!(place.input_schema["properties"]["request_id"].is_object());
    assert_eq!(tools[1].annotations["destructiveHint"], json!(true));
    assert!(
        tools[1].input_schema.get("required").is_none(),
        "once: none adds nothing"
    );
    assert_eq!(tools[2].annotations["readOnlyHint"], json!(true));
}

#[test]
fn a_tool_of_an_area_is_offered_only_when_the_app_names_its_area() {
    let d = domain("crm");
    let contact = d.aggregate("contact", json!({}));
    contact.command("Add", |_, _: Value, _, _| Ok(vec![]));
    contact.command("Merge", |_, _: Value, _, _| Ok(vec![]));
    d.command("Add").tool(Tool::new("Adds a contact"));
    d.command("Merge")
        .tool(Tool::new("Merges two contacts").area("crm.admin"));
    let names = |areas: &[String]| -> Vec<String> {
        tools_of(std::slice::from_ref(&d), "mcp", areas)
            .unwrap()
            .into_iter()
            .map(|t| t.name)
            .collect()
    };
    assert_eq!(names(&[]), ["crm_Add"]);
    assert_eq!(names(&["crm.admin".to_owned()]), ["crm_Add", "crm_Merge"]);
}

#[test]
fn a_tool_needs_a_description_one_aggregate_and_a_unique_valid_name() {
    let d = domain("shop");
    for name in ["a", "b"] {
        d.aggregate(name, json!({}))
            .command("Do", |_, _: Value, _, _| Ok(vec![]));
    }
    d.command("Do").tool(Tool::new("Does it"));
    assert!(
        tools_of(std::slice::from_ref(&d), "mcp", &[])
            .err()
            .unwrap()
            .to_string()
            .contains("several aggregates")
    );
    d.command("Do").tool(Tool::new("Does it").aggregate("a"));
    assert_eq!(
        tools_of(std::slice::from_ref(&d), "mcp", &[]).unwrap()[0]
            .aggregate_type
            .as_deref(),
        Some("a"),
        "declared again: the same declaration"
    );
    d.command("Nothing").tool(Tool::new("No handler"));
    assert!(
        tools_of(&[d], "mcp", &[])
            .err()
            .unwrap()
            .to_string()
            .contains("no aggregate")
    );
    let e = domain("x");
    e.aggregate("a", json!({}))
        .command("Do", |_, _: Value, _, _| Ok(vec![]));
    e.command("Do").tool(Tool::new(" "));
    assert!(
        tools_of(std::slice::from_ref(&e), "mcp", &[])
            .err()
            .unwrap()
            .to_string()
            .contains("description")
    );
    e.command("Do").tool(Tool::new("ok").name("has space"));
    assert!(
        tools_of(&[e], "mcp", &[])
            .err()
            .unwrap()
            .to_string()
            .contains("letters, digits")
    );
}

#[test]
fn input_is_checked_against_the_schemas_keywords() {
    let schema = json!({
        "type": "object",
        "properties": {
            "sku": { "type": "string", "minLength": 2, "pattern": "^[a-z-]+$" },
            "qty": { "type": "integer", "minimum": 1, "maximum": 10 },
            "kind": { "enum": ["steel", "wood"] },
            "tags": { "type": "array", "items": { "type": "string" }, "maxItems": 2 },
        },
        "required": ["sku", "qty"],
        "additionalProperties": false,
    });
    assert!(
        check_schema(
            &json!({ "sku": "ab", "qty": 3, "kind": "wood", "tags": ["x"] }),
            &schema,
            "input"
        )
        .is_empty()
    );
    assert_eq!(
        check_schema(
            &json!({ "sku": "A", "qty": 1.5, "kind": "gold", "tags": [1, "a", "b"], "extra": true }),
            &schema,
            "input"
        ),
        [
            "input.sku: at least 2 characters",
            "input.sku: must match ^[a-z-]+$",
            "input.qty: must be integer",
            "input.kind: must be one of \"steel\", \"wood\"",
            "input.tags: at most 2 items",
            "input.tags[0]: must be string",
            "input.extra: not expected",
        ]
    );
    assert_eq!(
        check_schema(&json!({}), &schema, "input"),
        ["input.sku: required", "input.qty: required"]
    );
    assert_eq!(
        check_schema(&json!([]), &schema, "input"),
        ["input: must be object"]
    );
}

#[tokio::test]
async fn a_retried_call_is_the_same_command_the_same_in_every_sdk() {
    // Through the protocol, without a kernel: the refusal names no command, so the IDs are
    // checked where the tool answers them, in the approval it holds (its ID comes from the
    // command's). The IDs themselves are the same as the TypeScript, Python and Go SDKs compute.
    let tools = tools_of(&[shop()], "mcp", &[]).unwrap();
    assert_eq!(
        kernable::__mcp_command_id(&tools[0], &json!({ "sku": "a", "request_id": "r1" }), 0),
        "mcp-54407fa335688aaa4dadcd6f679e5902"
    );
    let mut by_args = tools[0].clone();
    by_args.once = Once::Args;
    let day = 1_796_025_600_000; // 2026-11-30T08:00:00Z
    let args = json!({ "sku": "ä", "qty": 2, "euros": 7.5, "tags": ["x", null], "nested": { "b": 1, "a": 2 }, "request_id": "ignored" });
    assert_eq!(
        kernable::__mcp_command_id(&by_args, &args, day),
        "mcp-855c3801138b4bec94e33c54c906266c"
    );
    assert_ne!(
        kernable::__mcp_command_id(&by_args, &args, day + 86_400_000),
        kernable::__mcp_command_id(&by_args, &args, day)
    );
    assert_ne!(
        kernable::__mcp_command_id(&tools[1], &json!({}), day),
        kernable::__mcp_command_id(&tools[1], &json!({}), day),
        "once: none"
    );
}

#[tokio::test]
async fn the_protocol_initialize_ping_tools_list_unknown_methods_and_tools_notifications() {
    let server = McpServer::new(
        None,
        Mcp::new().enabled(true).instructions("Buy carefully"),
        tools_of(&[shop()], "mcp", &[]).unwrap(),
        "shop",
        "1.2.0",
    );
    let mut caller = McpCaller::default();
    let init = server
        .handle(&json!({ "jsonrpc": "2.0", "id": 1, "method": "initialize", "params": { "protocolVersion": "2025-06-18", "clientInfo": { "name": "claude", "version": "1" } } }), &mut caller)
        .await
        .unwrap();
    assert_eq!(
        init["result"],
        json!({ "protocolVersion": "2025-06-18", "capabilities": { "tools": { "listChanged": false } }, "serverInfo": { "name": "shop", "version": "1.2.0" }, "instructions": "Buy carefully" })
    );
    let newer = server
        .handle(&json!({ "jsonrpc": "2.0", "id": 2, "method": "initialize", "params": { "protocolVersion": "2099-01-01" } }), &mut McpCaller::default())
        .await
        .unwrap();
    assert_eq!(
        newer["result"]["protocolVersion"], "2025-11-25",
        "an unknown version: our newest"
    );
    let ping = server
        .handle(
            &json!({ "jsonrpc": "2.0", "id": 3, "method": "ping" }),
            &mut caller,
        )
        .await
        .unwrap();
    assert_eq!(ping["result"], json!({}));
    let list = server
        .handle(
            &json!({ "jsonrpc": "2.0", "id": 4, "method": "tools/list" }),
            &mut caller,
        )
        .await
        .unwrap();
    assert_eq!(list["result"]["tools"].as_array().unwrap().len(), 4);
    let nope = server
        .handle(
            &json!({ "jsonrpc": "2.0", "id": 5, "method": "nope" }),
            &mut caller,
        )
        .await
        .unwrap();
    assert_eq!(nope["error"]["code"], -32601);
    let no_tool = server
        .handle(&json!({ "jsonrpc": "2.0", "id": 6, "method": "tools/call", "params": { "name": "nope" } }), &mut caller)
        .await
        .unwrap();
    assert_eq!(no_tool["error"]["code"], -32602);
    assert!(
        server
            .handle(
                &json!({ "jsonrpc": "2.0", "method": "notifications/initialized" }),
                &mut caller
            )
            .await
            .is_none()
    );
    let bad = server
        .handle(&json!({ "jsonrpc": "2.0", "id": 7, "method": "tools/call", "params": { "name": "shop_Place", "arguments": { "sku": 1 } } }), &mut caller)
        .await
        .unwrap();
    assert_eq!(bad["result"]["isError"], true);
    assert_eq!(
        bad["result"]["content"][0]["text"],
        "invalid_input: input.euros: required; input.request_id: required; input.sku: must be string"
    );
}

/// One HTTP/1.1 request, its connection closed after: status, headers (names lower case) and
/// the body as JSON (Null when empty).
async fn http(
    port: u16,
    method: &str,
    body: Option<&Value>,
    headers: &[(&str, &str)],
) -> (u16, BTreeMap<String, String>, Value) {
    let mut stream = tokio::net::TcpStream::connect(("127.0.0.1", port))
        .await
        .unwrap();
    let body = body.map(Value::to_string).unwrap_or_default();
    let mut request = format!(
        "{method} /mcp HTTP/1.1\r\nhost: 127.0.0.1\r\nconnection: close\r\ncontent-type: application/json\r\ncontent-length: {}\r\n",
        body.len()
    );
    for (k, v) in headers {
        request.push_str(&format!("{k}: {v}\r\n"));
    }
    request.push_str("\r\n");
    request.push_str(&body);
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).await.unwrap();
    let (head, body) = response.split_once("\r\n\r\n").unwrap();
    let mut lines = head.split("\r\n");
    let status = lines
        .next()
        .unwrap()
        .split(' ')
        .nth(1)
        .unwrap()
        .parse()
        .unwrap();
    let headers = lines
        .filter_map(|l| l.split_once(':'))
        .map(|(k, v)| (k.trim().to_ascii_lowercase(), v.trim().to_owned()))
        .collect();
    (
        status,
        headers,
        if body.is_empty() {
            Value::Null
        } else {
            serde_json::from_str(body).unwrap()
        },
    )
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

#[tokio::test(flavor = "multi_thread")]
async fn an_agent_orders_over_mcp_recorded_once_refused_over_the_limit_approved_by_a_person() {
    let kernel = TestKernel::new(&["shop.*", "mcp.*"], &[]);
    kernel.start().await;
    let kernable = kernel.client();
    let shop = domain("shop");
    shop.aggregate("order", json!({}))
        .command("Place", |_, data: Value, _, _| {
            if data["euros"].as_f64() > Some(5000.0) {
                return Err(
                    Rejected::new("orders over €5,000 are not allowed").code("limit_exceeded")
                );
            }
            Ok(vec![NewEvent::new("OrderPlaced", data)])
        });
    shop.command("Place").tool(
        Tool::new("Orders material from the supplier. Up to €1,000 at once, up to €5,000 with a person's approval.")
            .input(json!({ "type": "object", "properties": { "sku": { "type": "string" }, "qty": { "type": "integer", "minimum": 1 },
                "euros": { "type": "number", "minimum": 0 } }, "required": ["sku", "qty", "euros"], "additionalProperties": false }))
            // Held only where a person may say yes: above €5,000 the command refuses anyway.
            .approval(|i| {
                let euros = i["euros"].as_f64().unwrap_or(0.0);
                (euros > 1000.0 && euros <= 5000.0).then(|| "orders over €1,000 need a person's approval".to_owned())
            }),
    );
    let orders = Arc::new(Mutex::new(Vec::<Value>::new()));
    let o = Arc::clone(&orders);
    let listed = Arc::clone(&orders);
    shop.read_model("orders")
        .on("OrderPlaced", move |data: Value, evt, ctx| {
            o.lock().unwrap().push(json!({ "id": evt.aggregate_id, "sku": data["sku"], "by": ctx.request.sender_identity,
                "client": ctx.request.attributes.get("mcp.client"),
                "approved_by": ctx.request.attributes.get("mcp.approved_by") }));
            async { Ok(()) }
        })
        .query("ListOrders", move |_: Value, _, _| {
            let rows = listed.lock().unwrap().clone();
            async move { Ok(json!({ "orders": rows })) }
        });
    shop.query("ListOrders")
        .tool(Tool::new("The orders placed so far"));
    let port = free_port();
    let app = kernable
        .app(
            App::new().service("shop").domain(&shop).mcp(
                Mcp::new()
                    .enabled(true)
                    .port(port)
                    .instructions("Order only what the stock needs.")
                    .authenticate(|r| {
                        (r.headers.get("authorization").map(String::as_str) == Some("Bearer alice"))
                            .then(|| RequestContext {
                                sender_identity: "alice".into(),
                                ..RequestContext::default()
                            })
                    }),
            ),
        )
        .unwrap();
    let running = {
        let app = app.clone();
        tokio::spawn(async move { app.run().await })
    };
    tokio::time::timeout(Duration::from_secs(10), app.ready())
        .await
        .expect("the app connects");
    assert_eq!(
        app.mcp().unwrap().where_(),
        format!("http://127.0.0.1:{port}/mcp")
    );
    let auth = ("authorization", "Bearer alice");

    // Signed in or refused; a browser only from an allowed origin; only POST.
    let ping = json!({ "jsonrpc": "2.0", "id": 0, "method": "ping" });
    assert_eq!(http(port, "POST", Some(&ping), &[]).await.0, 401);
    assert_eq!(
        http(
            port,
            "POST",
            Some(&ping),
            &[auth, ("origin", "https://evil.example")]
        )
        .await
        .0,
        403
    );
    assert_eq!(http(port, "GET", None, &[auth]).await.0, 405);
    assert_eq!(
        http(
            port,
            "POST",
            Some(&ping),
            &[auth, ("mcp-protocol-version", "1999-01-01")]
        )
        .await
        .0,
        400
    );
    let (status, headers, init) = http(port, "POST", Some(&json!({ "jsonrpc": "2.0", "id": 1, "method": "initialize",
        "params": { "protocolVersion": "2025-06-18", "capabilities": {}, "clientInfo": { "name": "claude-desktop", "version": "1.0" } } })), &[auth]).await;
    assert_eq!(status, 200);
    assert_eq!(
        init["result"]["instructions"],
        "Order only what the stock needs."
    );
    let session = headers["mcp-session-id"].clone();
    let with = [
        auth,
        ("mcp-session-id", session.as_str()),
        ("mcp-protocol-version", "2025-06-18"),
    ];
    assert_eq!(
        http(
            port,
            "POST",
            Some(&json!({ "jsonrpc": "2.0", "method": "notifications/initialized" })),
            &with
        )
        .await
        .0,
        202
    );
    let list = http(
        port,
        "POST",
        Some(&json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/list" })),
        &with,
    )
    .await
    .2;
    let names: Vec<&str> = list["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["name"].as_str().unwrap())
        .collect();
    assert_eq!(
        names,
        [
            "shop_Place",
            "shop_ListOrders",
            "kernable_GetEvents",
            "kernable_FindEvents",
            "kernable_GetCase",
            "kernable_ListCases",
            "mcp_approval"
        ]
    );
    let call = |name: &'static str, args: Value| {
        let with = with.map(|(k, v)| (k, v.to_owned()));
        async move {
            let with: Vec<(&str, &str)> = with.iter().map(|(k, v)| (*k, v.as_str())).collect();
            http(port, "POST", Some(&json!({ "jsonrpc": "2.0", "id": 9, "method": "tools/call", "params": { "name": name, "arguments": args } })), &with)
                .await
                .2["result"]
                .clone()
        }
    };

    // Within the limit: placed at once; the person and the client recorded; a retry is the same order.
    let placed = call(
        "shop_Place",
        json!({ "sku": "steel-4mm", "qty": 20, "euros": 750, "request_id": "r1" }),
    )
    .await;
    assert!(placed.get("isError").is_none(), "{placed}");
    assert_eq!(placed["structuredContent"]["committed"], true);
    assert_eq!(
        placed["structuredContent"]["events"][0]["data"],
        json!({ "sku": "steel-4mm", "qty": 20, "euros": 750 })
    );
    let again = call(
        "shop_Place",
        json!({ "sku": "steel-4mm", "qty": 20, "euros": 750, "request_id": "r1" }),
    )
    .await;
    assert_eq!(
        again["structuredContent"], placed["structuredContent"],
        "retried: the same order"
    );
    let listed = call("shop_ListOrders", json!({})).await["structuredContent"]["orders"].clone();
    assert_eq!(listed.as_array().unwrap().len(), 1);
    assert_eq!(
        (listed[0]["by"].as_str(), listed[0]["client"].as_str()),
        (Some("alice"), Some("claude-desktop 1.0"))
    );
    // Wrong input and the hard limit: clear refusals.
    let wrong = call(
        "shop_Place",
        json!({ "sku": "x", "qty": 0, "euros": 10, "request_id": "r2" }),
    )
    .await;
    assert_eq!(
        (
            wrong["isError"].clone(),
            wrong["content"][0]["text"].clone()
        ),
        (json!(true), json!("invalid_input: input.qty: at least 1"))
    );
    let over = call(
        "shop_Place",
        json!({ "sku": "crane", "qty": 1, "euros": 6000, "request_id": "r3" }),
    )
    .await;
    assert_eq!(
        over["content"][0]["text"],
        "limit_exceeded: orders over €5,000 are not allowed"
    );
    // Above €1,000: held for a person.
    let held = call(
        "shop_Place",
        json!({ "sku": "copper", "qty": 5, "euros": 2500, "request_id": "r4" }),
    )
    .await;
    assert_eq!(held["structuredContent"]["state"], "pending", "{held}");
    let id = held["structuredContent"]["approval_id"]
        .as_str()
        .unwrap()
        .to_owned();
    assert!(
        held["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("A person has to approve it")
    );
    let again = call(
        "shop_Place",
        json!({ "sku": "copper", "qty": 5, "euros": 2500, "request_id": "r4" }),
    )
    .await;
    assert_eq!(
        again["structuredContent"], held["structuredContent"],
        "retried: the same approval"
    );
    let pending = call("mcp_approval", json!({ "approval_id": id })).await;
    assert_eq!(
        (
            pending["structuredContent"]["state"].as_str(),
            pending["structuredContent"]["requested_by"].as_str()
        ),
        (Some("pending"), Some("alice"))
    );
    let waiting: Vec<Value> = kernable
        .query(Query::new("mcp", "ListApprovals").data(json!({ "state": "pending" })))
        .await
        .unwrap();
    assert_eq!(waiting.len(), 1);
    // Another tenant sees none of them.
    let elsewhere: Vec<Value> = kernable
        .query(
            Query::new("mcp", "ListApprovals")
                .data(json!({}))
                .tenant("other"),
        )
        .await
        .unwrap();
    assert!(elsewhere.is_empty(), "{elsewhere:?}");
    let one: Value = kernable
        .query(
            Query::new("mcp", "GetApproval")
                .data(json!({ "id": id }))
                .tenant("other"),
        )
        .await
        .unwrap();
    assert_eq!(one, Value::Null);
    let bob = RequestContext {
        sender_identity: "bob".into(),
        ..RequestContext::default()
    };
    assert!(
        approve(
            &kernable,
            &id,
            ApprovalOptions::new(bob.clone()).note("ok for the copper")
        )
        .await
        .unwrap()
        .is_committed()
    );
    let mut status = Value::Null;
    for _ in 0..100 {
        status =
            call("mcp_approval", json!({ "approval_id": id })).await["structuredContent"].clone();
        if status["state"] == "carried_out" || status["state"] == "failed" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(
        (
            status["state"].as_str(),
            status["decided_by"].as_str(),
            status["note"].as_str()
        ),
        (Some("carried_out"), Some("bob"), Some("ok for the copper")),
        "{status}"
    );
    let placed = call("shop_ListOrders", json!({})).await["structuredContent"]["orders"].clone();
    assert_eq!(placed.as_array().unwrap().len(), 2);
    // Placed as the person the agent worked for; the approver on record.
    assert_eq!(
        (placed[1]["by"].as_str(), placed[1]["approved_by"].as_str()),
        (Some("alice"), Some("bob"))
    );
    assert!(
        !approve(&kernable, &id, ApprovalOptions::new(bob.clone()))
            .await
            .unwrap()
            .is_committed(),
        "decided already"
    );
    // Declined: never placed.
    let other = call(
        "shop_Place",
        json!({ "sku": "gold", "qty": 1, "euros": 4000, "request_id": "r5" }),
    )
    .await["structuredContent"]["approval_id"]
        .as_str()
        .unwrap()
        .to_owned();
    assert!(
        decline(
            &kernable,
            &other,
            ApprovalOptions::new(bob).note("too dear")
        )
        .await
        .unwrap()
        .is_committed()
    );
    assert_eq!(
        call("mcp_approval", json!({ "approval_id": other })).await["structuredContent"]["state"],
        "declined"
    );
    assert_eq!(
        call("shop_ListOrders", json!({})).await["structuredContent"]["orders"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    assert_eq!(
        call("mcp_approval", json!({ "approval_id": "a-none" })).await["isError"],
        true
    );
    app.stop();
    running.await.unwrap().unwrap();
}

/// Set for the child process of [`over_stdio_the_agent_starts_the_app_talks_json_lines_and_the_app_ends_with_its_input`].
const STDIO_CHILD: &str = "KERNABLE_TEST_MCP_STDIO_CHILD";

/// The app an agent starts for MCP over stdio, in a child process; does nothing in a normal run.
#[tokio::test(flavor = "multi_thread")]
async fn mcp_stdio_child() {
    if std::env::var_os(STDIO_CHILD).is_none() {
        return;
    }
    let kernable = kernable::Kernable::new(
        kernable::Options::new(std::env::var("KERNABLE_KEY").unwrap())
            .url(std::env::var("KERNABLE_URL").unwrap()),
    )
    .unwrap();
    let notes = domain("notes");
    notes
        .aggregate("note", json!({}))
        .command("Write", |_, data: Value, _, _| {
            Ok(vec![NewEvent::new("Written", data)])
        });
    notes.command("Write").tool(
        Tool::new("Writes a note")
            .input(json!({ "type": "object", "properties": { "text": { "type": "string" } }, "required": ["text"] }))
            .once(Once::Args),
    );
    let app = kernable
        .app(
            App::new()
                .service("notes")
                .domain(&notes)
                .mcp(Mcp::new().context(RequestContext {
                    sender_identity: "carol".into(),
                    ..RequestContext::default()
                })),
        )
        .unwrap();
    app.run().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn over_stdio_the_agent_starts_the_app_talks_json_lines_and_the_app_ends_with_its_input() {
    let kernel = TestKernel::new(&["notes.*"], &[]);
    kernel.start().await;
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args([
            "mcp_stdio_child",
            "--exact",
            "--nocapture",
            "--test-threads=1",
        ])
        .env(STDIO_CHILD, "1")
        .env("KERNABLE_MCP", "stdio")
        .env("KERNABLE_URL", &kernel.url)
        .env("KERNABLE_KEY", &kernel.app_key)
        .env("KERNABLE_LOG", "warn")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdin = child.stdin.take().unwrap();
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    // The test harness prints on stdout too, its "test mcp_stdio_child ... " without a line
    // break before the app's first answer; a real app's stdout holds only the JSON lines.
    let mut ask = |message: Value| -> Value {
        writeln!(stdin, "{message}").unwrap();
        loop {
            let line = lines.next().expect("an answer").unwrap();
            if let Some(start) = line.find("{\"jsonrpc\"") {
                return serde_json::from_str(&line[start..]).unwrap();
            }
        }
    };
    let init = ask(
        json!({ "jsonrpc": "2.0", "id": 1, "method": "initialize", "params": { "protocolVersion": "2025-11-25", "clientInfo": { "name": "cli" } } }),
    );
    assert_eq!(init["result"]["serverInfo"]["name"], "notes");
    let first = ask(
        json!({ "jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": { "name": "notes_Write", "arguments": { "text": "call the supplier" } } }),
    );
    assert_eq!(
        first["result"]["structuredContent"]["committed"], true,
        "{first}"
    );
    let second = ask(
        json!({ "jsonrpc": "2.0", "id": 3, "method": "tools/call", "params": { "name": "notes_Write", "arguments": { "text": "call the supplier" } } }),
    );
    assert_eq!(
        second["result"]["structuredContent"], first["result"]["structuredContent"],
        "once: args: the same note"
    );
    let aggregate = first["result"]["structuredContent"]["events"][0]["aggregateId"]
        .as_str()
        .unwrap()
        .to_owned();
    assert!(
        aggregate.starts_with("note-") && aggregate.len() == 21,
        "{aggregate}"
    );
    drop(ask);
    drop(stdin);
    let status = tokio::task::spawn_blocking(move || child.wait())
        .await
        .unwrap()
        .unwrap();
    assert!(status.success(), "the app ends once the agent's input ends");
}

#[tokio::test(flavor = "multi_thread")]
async fn the_kernels_events_and_process_cases_as_tools_vault_fields_left_out() {
    let kernel = TestKernel::new(&["shop.*", "mcp.*"], &[]);
    kernel.start().await;
    let kernable = kernel.client();
    let shop = domain("shop");
    shop.event("CustomerRegistered", 1)
        .personal(&["email"], |_, id| id.to_owned());
    shop.aggregate("customer", json!({}))
        .command("Register", |_, data: Value, _, _| {
            Ok(vec![NewEvent::new("CustomerRegistered", data)])
        });
    let order = shop.aggregate("order", json!({}));
    order.command("Place", |_, data: Value, _, _| {
        Ok(vec![NewEvent::new("OrderPlaced", data)])
    });
    order.command("Confirm", |_, _: Value, _, _| {
        Ok(vec![NewEvent::new("OrderConfirmed", ())])
    });
    shop.process("fulfilment")
        .start_named(
            "OrderPlaced",
            Start::key("aggregate_id").data([("order_id", "aggregate_id")]),
        )
        .command_named("confirm", "order.Confirm", Send::aggregate("case.order_id"))
        .end("done");
    let port = free_port();
    let ann = RequestContext {
        sender_identity: "ann".into(),
        ..RequestContext::default()
    };
    let app = kernable
        .app(
            App::new()
                .service("shop")
                .domain(&shop)
                .mcp(Mcp::new().enabled(true).port(port).context(ann.clone())),
        )
        .unwrap();
    let running = {
        let app = app.clone();
        tokio::spawn(async move { app.run().await })
    };
    tokio::time::timeout(Duration::from_secs(10), app.ready())
        .await
        .expect("the app connects");
    let call = |name: &'static str, args: Value| async move {
        http(port, "POST", Some(&json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": { "name": name, "arguments": args } })), &[])
            .await
            .2["result"]
            .clone()
    };
    kernable
        .submit(
            kernable::Submit::new("shop", "customer", "c1", "Register")
                .data(json!({ "email": "ann@example.com" }))
                .context(ann.clone()),
        )
        .await
        .unwrap();
    kernable
        .submit(
            kernable::Submit::new("shop", "order", "o1", "Place")
                .data(json!({ "customerId": "c1" }))
                .context(ann),
        )
        .await
        .unwrap();
    let mut history = Value::Null;
    for _ in 0..100 {
        history = call(
            "kernable_GetEvents",
            json!({ "aggregateType": "shop.order", "aggregateId": "o1" }),
        )
        .await["structuredContent"]["events"]
            .clone();
        if history.as_array().is_some_and(|h| h.len() >= 2) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(
        (history[0]["type"].as_str(), history[1]["type"].as_str()),
        (Some("shop.OrderPlaced"), Some("shop.OrderConfirmed")),
        "{history}"
    );
    assert_eq!(history[0]["by"], "ann");
    let found = call(
        "kernable_FindEvents",
        json!({ "type": "shop.CustomerRegistered" }),
    )
    .await["structuredContent"]["events"]
        .clone();
    assert_eq!(
        (found[0]["data"].clone(), found[0]["redacted"].clone()),
        (json!({ "email": null }), json!(["email"])),
        "personal data never reaches the model"
    );
    assert_eq!(
        call(
            "kernable_FindEvents",
            json!({ "type": "shop.*", "limit": 1 })
        )
        .await["structuredContent"]["events"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    let mut cases = Value::Null;
    for _ in 0..100 {
        cases = call(
            "kernable_ListCases",
            json!({ "process": "shop.fulfilment", "key": "o1" }),
        )
        .await["structuredContent"]["cases"]
            .clone();
        if cases[0]["state"] == "ended" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(cases[0]["state"], "ended", "{cases}");
    let case_id = cases[0]["caseId"].as_str().unwrap().to_owned();
    let c = call(
        "kernable_GetCase",
        json!({ "process": "shop.fulfilment", "caseId": case_id }),
    )
    .await["structuredContent"]
        .clone();
    assert_eq!(
        (c["key"].as_str(), c["end"].as_str()),
        (Some("o1"), Some("done")),
        "{c}"
    );
    assert_eq!(
        (
            c["steps"][0]["step"].as_str(),
            c["steps"][0]["outcome"].as_str()
        ),
        (Some("confirm"), Some("committed"))
    );
    assert_eq!(
        call(
            "kernable_GetCase",
            json!({ "process": "shop.fulfilment", "caseId": "nope" })
        )
        .await["isError"],
        true
    );
    app.stop();
    running.await.unwrap().unwrap();
}

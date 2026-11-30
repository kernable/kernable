//! The kit's MCP tools (`mcp_tools.json`, a copy of kits/fixtures/mcp-tools.json): what an AI
//! agent may call for a person: the reads as soon as the app switches MCP on, the writes that
//! change who may do what once allowed (`Mcp::new().allow("kit.groups")`). Sign-in, passwords,
//! keys and the like are never tools.

use kernable::{Domain, Tool};
use serde_json::Value;

/// The kit's tools, as the file lists them.
pub const KIT_TOOLS: &str = include_str!("mcp_tools.json");

/// The kit's tools, parsed: `{ type, kind, area, description, input?, aggregateIdField?, destructive? }`.
pub fn kit_tools() -> Vec<Value> {
    let file: Value = serde_json::from_str(KIT_TOOLS).expect("the kit's mcp_tools.json is JSON");
    file["tools"].as_array().cloned().unwrap_or_default()
}

/// Declares the kit's tools on its domains (the writes only offered once allowed).
pub fn declare_kit_tools(domains: &[Domain]) {
    for t in kit_tools() {
        let text = |k: &str| t[k].as_str().unwrap_or("").to_owned();
        let qualified = text("type");
        let (name, tool_type) = qualified.split_once('.').expect("a qualified type");
        let Some(domain) = domains.iter().find(|d| d.name() == name) else {
            panic!("the kit's tool {qualified}: no domain {name}");
        };
        let mut tool = Tool::new(text("description"));
        // The writes that change who may do what need allowing; the reads have no area.
        if let Some(area) = t.get("area").and_then(Value::as_str) {
            tool = tool.area(area);
        }
        if let Some(input) = t.get("input").filter(|i| i.is_object()) {
            tool = tool.input(input.clone());
        }
        if let Some(field) = t.get("aggregateIdField").and_then(Value::as_str) {
            tool = tool.aggregate_id_field(field);
        }
        if t.get("destructive") == Some(&Value::Bool(true)) {
            tool = tool.destructive();
        }
        if text("kind") == "query" {
            domain.query(tool_type).tool(tool);
        } else {
            domain.command(tool_type).tool(tool);
        }
    }
}

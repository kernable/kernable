//! MCP (Model Context Protocol): an app's commands and queries as tools for AI agents.
//!
//! The protocol is implemented here (JSON-RPC 2.0 over stdio or Streamable HTTP, on a small
//! HTTP/1.1 server of its own), without an MCP library: `initialize`, `ping`, `tools/list` and
//! `tools/call`. Switched on per app ([`crate::App::mcp`], `KERNABLE_MCP`); only commands and
//! queries declared with a tool are offered:
//!
//! ```ignore
//! shop_domain.command("Place").tool(
//!     Tool::new("Orders material from the supplier")
//!         .input(json!({ "type": "object", "properties": { "sku": { "type": "string" } }, "required": ["sku"] }))
//!         .approval(|i| (i["euros"].as_f64() > Some(1000.0)).then(|| "over €1,000".to_owned())),
//! );
//! let app = kernable.app(App::new().service("shop").domain(&shop_domain).mcp(Mcp::new().enabled(true)))?;
//! ```
//!
//! Every call is a normal command or query, signed with the app's key; the agent's client is
//! recorded in its context's `attributes` (`mcp.client`, `mcp.tool`), the person in
//! `sender_identity`, so middleware decides as for any request.

use std::{
    collections::{BTreeMap, HashMap},
    fmt::Write as _,
    sync::{Arc, Mutex},
};

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::TcpListener,
    sync::Notify,
};

use crate::{
    Domain, Error, Kernable, Outcome, Query, Rejected, RequestContext, StoredEvent, Submit,
    context::Timestamp, domain,
};

/// The MCP protocol versions this server speaks, newest first.
pub const MCP_VERSIONS: [&str; 3] = ["2025-11-25", "2025-06-18", "2025-03-26"];
/// The tool the model asks how an approval stands.
pub const APPROVAL_TOOL: &str = "mcp_approval";
const REQUEST_ID: &str = "request_id";

/// How an MCP tool keeps a command from running twice when an AI model calls it again (after a
/// timeout, say).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Once {
    /// The tool's input gets a `request_id` the model is told to reuse when it retries the same
    /// request; the same `request_id` is the same command (the default for commands).
    #[default]
    Field,
    /// The same arguments on the same day (UTC) are the same command.
    Args,
    /// Every call is a new command (queries are always `None`).
    None,
}

type InputFn<T> = Arc<dyn Fn(&Value) -> T + Send + Sync>;

/// A command or query offered to AI agents as an MCP tool, declared on the domain:
/// `shop_domain.command("Place").tool(Tool::new("Orders material").input(json!({...})))`. Only
/// what is declared is offered. Built with methods that each return the changed tool.
#[derive(Clone)]
pub struct Tool {
    description: String,
    title: Option<String>,
    name: Option<String>,
    input: Option<Value>,
    output: Option<Value>,
    once: Option<Once>,
    aggregate: Option<String>,
    aggregate_id_field: Option<String>,
    aggregate_id: Option<InputFn<String>>,
    approval: Option<InputFn<Option<String>>>,
    destructive: bool,
    area: Option<String>,
}

impl Tool {
    /// A tool with what it does, for the model: when to use it, what it changes.
    pub fn new(description: impl Into<String>) -> Tool {
        Tool {
            description: description.into(),
            title: None,
            name: None,
            input: None,
            output: None,
            once: None,
            aggregate: None,
            aggregate_id_field: None,
            aggregate_id: None,
            approval: None,
            destructive: false,
            area: None,
        }
    }

    /// The tool needs allowing: offered only when the app allows its area ([`Mcp::allow`]). For
    /// tools that change who may do what (the kit's `kit.groups`, `kit.invitations`,
    /// `kit.memberships`) or that no middleware would check. Without an area a tool is offered
    /// as soon as MCP is on.
    pub fn area(mut self, area: impl Into<String>) -> Tool {
        self.area = Some(area.into());
        self
    }

    /// A short name for people (clients show it).
    pub fn title(mut self, title: impl Into<String>) -> Tool {
        self.title = Some(title.into());
        self
    }

    /// The tool's name; default `<domain>_<type>` (`shop_Place`). Letters, digits, `_` and
    /// `-`, up to 64.
    pub fn name(mut self, name: impl Into<String>) -> Tool {
        self.name = Some(name.into());
        self
    }

    /// The input as a JSON Schema of an object (default: no input). The SDK checks a call
    /// against it before anything is sent: `type`, `properties`, `required`,
    /// `additionalProperties`, `enum`, `const`, `minimum`, `maximum`, `minLength`, `maxLength`,
    /// `pattern` (a few forms: `^…$` of literal characters and classes), `items`, `minItems`,
    /// `maxItems`; other keywords are passed on to the model but not checked.
    pub fn input(mut self, schema: Value) -> Tool {
        self.input = Some(schema);
        self
    }

    /// Queries: the answer as a JSON Schema of an object, for the model.
    pub fn output(mut self, schema: Value) -> Tool {
        self.output = Some(schema);
        self
    }

    /// Commands: how a retried call stays one command; default [`Once::Field`].
    pub fn once(mut self, once: Once) -> Tool {
        self.once = Some(once);
        self
    }

    /// Commands: the aggregate type, if more than one of the domain's aggregates handles it.
    pub fn aggregate(mut self, aggregate_type: impl Into<String>) -> Tool {
        self.aggregate = Some(aggregate_type.into());
        self
    }

    /// Commands: the input field that holds the aggregate's ID. Default: the input's `id`, if
    /// it has one; else a new aggregate whose ID comes from the command's ID, so a retried call
    /// reaches the same one.
    pub fn aggregate_id_field(mut self, field: impl Into<String>) -> Tool {
        self.aggregate_id_field = Some(field.into());
        self
    }

    /// Commands: the aggregate's ID from the input, instead of a field.
    pub fn aggregate_id(mut self, f: impl Fn(&Value) -> String + Send + Sync + 'static) -> Tool {
        self.aggregate_id = Some(Arc::new(f));
        self
    }

    /// Commands: when a person must approve the call first: return a reason to hold it, `None`
    /// to run it at once. The tool answers "needs approval" with an ID, the model can ask
    /// `mcp_approval` how it stands, and the command runs once a person approves it
    /// ([`approve`]). It decides before the command runs: hold only what a person may allow.
    pub fn approval(
        mut self,
        f: impl Fn(&Value) -> Option<String> + Send + Sync + 'static,
    ) -> Tool {
        self.approval = Some(Arc::new(f));
        self
    }

    /// Commands: the tool may destroy or overwrite something (a hint for clients).
    pub fn destructive(mut self) -> Tool {
        self.destructive = true;
        self
    }
}

/// What an HTTP request to the MCP endpoint says, for [`Mcp::authenticate`].
pub struct McpRequest {
    /// `POST`, `DELETE`, ...
    pub method: String,
    pub path: String,
    /// The headers, their names in lower case.
    pub headers: BTreeMap<String, String>,
}

type Authenticate = Arc<dyn Fn(&McpRequest) -> Option<RequestContext> + Send + Sync>;

/// MCP for an app ([`crate::App::mcp`]): off unless [`Mcp::enabled`]. `KERNABLE_MCP`
/// overrides it, the transport, host and port: `off`, `on`, `stdio`, `http`, `http:<port>` or
/// `http:<host>:<port>`, so operations switch it per environment without a code change.
#[derive(Clone)]
pub struct Mcp {
    enabled: bool,
    stdio: bool,
    port: u16,
    host: String,
    path: String,
    name: Option<String>,
    instructions: Option<String>,
    context: RequestContext,
    authenticate: Option<Authenticate>,
    origins: Vec<String>,
    approvals: String,
    allow: Vec<String>,
    checked: Option<bool>,
}

impl Default for Mcp {
    fn default() -> Mcp {
        Mcp {
            enabled: false,
            stdio: false,
            port: 7700,
            host: "127.0.0.1".into(),
            path: "/mcp".into(),
            name: None,
            instructions: None,
            context: RequestContext::default(),
            authenticate: None,
            origins: Vec::new(),
            approvals: "mcp".into(),
            allow: Vec::new(),
            checked: None,
        }
    }
}

impl Mcp {
    /// MCP off, with its defaults: HTTP on `127.0.0.1:7700` at `/mcp`.
    pub fn new() -> Mcp {
        Mcp::default()
    }

    /// Serve the app's tools.
    pub fn enabled(mut self, enabled: bool) -> Mcp {
        self.enabled = enabled;
        self
    }

    /// Over stdin and stdout instead of HTTP: the agent starts the app.
    pub fn stdio(mut self) -> Mcp {
        self.stdio = true;
        self
    }

    /// HTTP: the port (default 7700; 0 for any free one).
    pub fn port(mut self, port: u16) -> Mcp {
        self.port = port;
        self
    }

    /// HTTP: the address to listen on (default `127.0.0.1`).
    pub fn host(mut self, host: impl Into<String>) -> Mcp {
        self.host = host.into();
        self
    }

    /// HTTP: the endpoint's path (default `/mcp`).
    pub fn path(mut self, path: impl Into<String>) -> Mcp {
        self.path = path.into();
        self
    }

    /// The server's name for clients (default: the app's service).
    pub fn name(mut self, name: impl Into<String>) -> Mcp {
        self.name = Some(name.into());
        self
    }

    /// What the model should know about the tools as a whole.
    pub fn instructions(mut self, instructions: impl Into<String>) -> Mcp {
        self.instructions = Some(instructions.into());
        self
    }

    /// The request context of every call: with stdio, the person the agent works for.
    pub fn context(mut self, context: RequestContext) -> Mcp {
        self.context = context;
        self
    }

    /// HTTP: who the person is, from the request (its `authorization` header, say): their
    /// request context, merged over [`Mcp::context`]; `None` refuses the request (401).
    pub fn authenticate(
        mut self,
        f: impl Fn(&McpRequest) -> Option<RequestContext> + Send + Sync + 'static,
    ) -> Mcp {
        self.authenticate = Some(Arc::new(f));
        self
    }

    /// HTTP: a browser origin allowed to call; a request with any other `origin` is refused.
    pub fn origin(mut self, origin: impl Into<String>) -> Mcp {
        self.origins.push(origin.into());
        self
    }

    /// Allows the tools of an area ([`Tool::area`]): the kit's writes that change who may do what
    /// (`kit.groups`, `kit.invitations`, `kit.memberships`; `kit` for all), or `kernable` for the
    /// event and process tools without a middleware on an open endpoint. Every other tool is
    /// offered as soon as MCP is on.
    pub fn allow(mut self, area: impl Into<String>) -> Mcp {
        self.allow.push(area.into());
        self
    }

    /// Whether a middleware checks every request per person (the kit's, or your own): the event
    /// and process tools are then offered on any endpoint. Detected when one of the app's
    /// listeners checks `*` or `kernable.*` (the kit does); say `true` when it runs in another
    /// service.
    pub fn checked(mut self, checked: bool) -> Mcp {
        self.checked = Some(checked);
        self
    }

    /// The domain of the approvals ([`Tool::approval`]), default `mcp`.
    pub fn approvals(mut self, domain: impl Into<String>) -> Mcp {
        self.approvals = domain.into();
        self
    }

    /// These options with `env` (`KERNABLE_MCP`) applied: `None` when MCP is off.
    pub fn settings(&self, env: Option<&str>) -> Result<Option<Mcp>, Error> {
        let mut s = self.clone();
        if let Some(value) = env.map(str::trim).filter(|v| !v.is_empty()) {
            let parts: Vec<&str> = value.split(':').collect();
            let invalid = || {
                Error::Config(format!(
                    "KERNABLE_MCP: off, on, stdio, http, http:<port> or http:<host>:<port>, not {value:?}"
                ))
            };
            match parts.as_slice() {
                ["off"] => s.enabled = false,
                ["on"] => s.enabled = true,
                ["stdio"] => (s.enabled, s.stdio) = (true, true),
                ["http", rest @ ..] if rest.len() <= 2 => {
                    (s.enabled, s.stdio) = (true, false);
                    if let [host, _] = rest {
                        s.host = (*host).to_owned();
                    }
                    if let Some(port) = rest.last() {
                        s.port = port.parse().map_err(|_| {
                            Error::Config(format!("MCP: a port from 0 to 65535, not {port}"))
                        })?;
                    }
                }
                _ => return Err(invalid()),
            }
        }
        Ok(s.enabled.then_some(s))
    }

    /// The domain of the approvals.
    pub(crate) fn approvals_domain_name(&self) -> &str {
        &self.approvals
    }

    /// The areas whose tools are allowed.
    pub(crate) fn allowed(&self) -> &[String] {
        &self.allow
    }

    /// Whether a middleware checks the requests, as set; `None`: detect it.
    pub(crate) fn is_checked(&self) -> Option<bool> {
        self.checked
    }

    /// Whether only this machine's users reach the endpoint: stdio, or a loopback address.
    pub(crate) fn is_local(&self) -> bool {
        self.stdio || matches!(self.host.as_str(), "127.0.0.1" | "::1" | "localhost")
    }
}

/// A tool as offered: its MCP description and what it runs.
#[derive(Clone)]
pub struct McpTool {
    pub name: String,
    pub title: Option<String>,
    pub description: String,
    pub input_schema: Value,
    pub output_schema: Option<Value>,
    pub annotations: Value,
    /// `command`, `query` or `approval`.
    pub kind: &'static str,
    pub domain: String,
    pub tool_type: String,
    pub aggregate_type: Option<String>,
    pub once: Once,
    tool: Tool,
}

fn valid_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 64
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
}

/// The tools the domains declare, checked: unique names, a known aggregate for each command.
/// The approvals' domain is left out; it adds the `mcp_approval` tool when a tool asks for
/// approval.
pub fn tools_of(
    domains: &[Domain],
    approvals: &str,
    allow: &[String],
) -> Result<Vec<McpTool>, Error> {
    let covers = |name: &str, area: &str| area == name || area.starts_with(&format!("{name}."));
    let offered = |t: &Tool| {
        t.area
            .as_ref()
            .is_none_or(|a| allow.iter().any(|n| covers(n, a)))
    };
    let mut tools = Vec::new();
    let mut approval = false;
    for d in domains {
        if d.name() == approvals {
            continue;
        }
        for (command_type, t) in d.command_tools().into_iter().filter(|(_, t)| offered(t)) {
            let aggregate = match &t.aggregate {
                Some(a) => a.clone(),
                None => {
                    let handling: Vec<String> = d
                        .aggregates()
                        .iter()
                        .filter(|a| a.command_types().contains(&command_type))
                        .map(|a| a.name().to_owned())
                        .collect();
                    match handling.as_slice() {
                        [one] => one.clone(),
                        [] => {
                            return Err(Error::Config(format!(
                                "MCP tool {}.{command_type}: no aggregate of the domain handles it: name one (aggregate)",
                                d.name()
                            )));
                        }
                        _ => {
                            return Err(Error::Config(format!(
                                "MCP tool {}.{command_type}: several aggregates handle it: name one (aggregate)",
                                d.name()
                            )));
                        }
                    }
                }
            };
            let once = t.once.unwrap_or_default();
            approval |= t.approval.is_some();
            tools.push(McpTool {
                input_schema: input_of(t.input.as_ref(), once)?,
                output_schema: None,
                annotations: json!({ "readOnlyHint": false, "destructiveHint": t.destructive, "idempotentHint": once != Once::None, "openWorldHint": false }),
                kind: "command",
                aggregate_type: Some(aggregate),
                once,
                ..described(d.name(), &command_type, t)?
            });
        }
        for (query_type, t) in d.query_tools().into_iter().filter(|(_, t)| offered(t)) {
            tools.push(McpTool {
                input_schema: input_of(t.input.as_ref(), Once::None)?,
                output_schema: t.output.clone(),
                annotations: json!({ "readOnlyHint": true, "openWorldHint": false }),
                kind: "query",
                aggregate_type: None,
                once: Once::None,
                ..described(d.name(), &query_type, t)?
            });
        }
    }
    if approval {
        let t = Tool::new("How a call that needed a person's approval stands: pending, declined, or carried out with its result. Ask again later while it is pending.")
            .title("Approval status")
            .name(APPROVAL_TOOL)
            .input(json!({ "type": "object", "properties": { "approval_id": { "type": "string", "description": "The ID the tool answered with." } }, "required": ["approval_id"], "additionalProperties": false }));
        tools.push(McpTool {
            input_schema: t.input.clone().unwrap_or_default(),
            output_schema: None,
            annotations: json!({ "readOnlyHint": true, "openWorldHint": false }),
            kind: "approval",
            aggregate_type: None,
            once: Once::None,
            ..described(approvals, "GetApproval", t)?
        });
    }
    let mut seen = std::collections::HashSet::new();
    for t in &tools {
        if !valid_name(&t.name) {
            return Err(Error::Config(format!(
                "MCP tool name {:?}: letters, digits, _ and -, up to 64 (set name)",
                t.name
            )));
        }
        if !seen.insert(t.name.clone()) {
            return Err(Error::Config(format!(
                "MCP: two tools are named {} (set name on one)",
                t.name
            )));
        }
    }
    Ok(tools)
}

fn described(domain: &str, tool_type: &str, t: Tool) -> Result<McpTool, Error> {
    if t.description.trim().is_empty() {
        return Err(Error::Config(format!(
            "MCP tool {domain}.{tool_type}: a description, for the model"
        )));
    }
    Ok(McpTool {
        name: t
            .name
            .clone()
            .unwrap_or_else(|| format!("{domain}_{tool_type}")),
        title: t.title.clone(),
        description: t.description.clone(),
        input_schema: Value::Null,
        output_schema: None,
        annotations: Value::Null,
        kind: "command",
        domain: domain.to_owned(),
        tool_type: tool_type.to_owned(),
        aggregate_type: None,
        once: Once::None,
        tool: t,
    })
}

/// The input schema as offered: an object, with `request_id` for [`Once::Field`].
fn input_of(input: Option<&Value>, once: Once) -> Result<Value, Error> {
    let mut s = Map::new();
    s.insert("type".into(), json!("object"));
    if let Some(Value::Object(given)) = input {
        for (k, v) in given {
            s.insert(k.clone(), v.clone());
        }
    }
    if s["type"] != json!("object") {
        return Err(Error::Config(
            "an MCP tool's input is an object schema".into(),
        ));
    }
    if once != Once::Field {
        return Ok(Value::Object(s));
    }
    let mut properties = s
        .get("properties")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    if properties.contains_key(REQUEST_ID) {
        return Err(Error::Config(format!(
            "an MCP tool with Once::Field has no input field {REQUEST_ID} of its own"
        )));
    }
    properties.insert(REQUEST_ID.into(), json!({
        "type": "string", "minLength": 1, "maxLength": 200,
        "description": "A new unique ID for this request. Reuse the same ID only to retry this very request (after a timeout, say): it then runs once.",
    }));
    let mut required: Vec<Value> = s
        .get("required")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    required.push(json!(REQUEST_ID));
    s.insert("properties".into(), Value::Object(properties));
    s.insert("required".into(), Value::Array(required));
    Ok(Value::Object(s))
}

/// What is wrong with `value` against `schema` (the keywords [`Tool::input`] lists); empty when
/// nothing.
pub fn check_schema(value: &Value, schema: &Value, at: &str) -> Vec<String> {
    let mut errors = Vec::new();
    if let Some(kind) = schema.get("type") {
        let kinds: Vec<&str> = match kind {
            Value::String(s) => vec![s.as_str()],
            Value::Array(a) => a.iter().filter_map(Value::as_str).collect(),
            _ => vec![],
        };
        if !kinds.is_empty() && !kinds.iter().any(|k| is_type(value, k)) {
            return vec![format!("{at}: must be {}", kinds.join(" or "))];
        }
    }
    if let Some(c) = schema.get("const")
        && canonical(c) != canonical(value)
    {
        errors.push(format!("{at}: must be {}", canonical(c)));
    }
    if let Some(Value::Array(options)) = schema.get("enum")
        && !options.iter().any(|o| canonical(o) == canonical(value))
    {
        let shown: Vec<String> = options.iter().map(canonical).collect();
        errors.push(format!("{at}: must be one of {}", shown.join(", ")));
    }
    if let Some(n) = value.as_f64() {
        if let Some(m) = schema.get("minimum").and_then(Value::as_f64)
            && n < m
        {
            errors.push(format!("{at}: at least {}", js_number(m)));
        }
        if let Some(m) = schema.get("maximum").and_then(Value::as_f64)
            && n > m
        {
            errors.push(format!("{at}: at most {}", js_number(m)));
        }
    }
    if let Value::String(s) = value {
        let length = s.chars().count() as f64;
        if let Some(m) = schema.get("minLength").and_then(Value::as_f64)
            && length < m
        {
            errors.push(format!("{at}: at least {} characters", js_number(m)));
        }
        if let Some(m) = schema.get("maxLength").and_then(Value::as_f64)
            && length > m
        {
            errors.push(format!("{at}: at most {} characters", js_number(m)));
        }
        if let Some(p) = schema.get("pattern").and_then(Value::as_str)
            && pattern_matches(p, s) == Some(false)
        {
            errors.push(format!("{at}: must match {p}"));
        }
    }
    if let Value::Array(items) = value {
        let n = items.len() as f64;
        if let Some(m) = schema.get("minItems").and_then(Value::as_f64)
            && n < m
        {
            errors.push(format!("{at}: at least {} items", js_number(m)));
        }
        if let Some(m) = schema.get("maxItems").and_then(Value::as_f64)
            && n > m
        {
            errors.push(format!("{at}: at most {} items", js_number(m)));
        }
        if let Some(item) = schema.get("items").filter(|i| i.is_object()) {
            for (i, v) in items.iter().enumerate() {
                errors.extend(check_schema(v, item, &format!("{at}[{i}]")));
            }
        }
    }
    if let Value::Object(object) = value {
        let properties = schema.get("properties").and_then(Value::as_object);
        for name in schema
            .get("required")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
        {
            if object.get(name).is_none_or(Value::is_null) {
                errors.push(format!("{at}.{name}: required"));
            }
        }
        let extra = schema.get("additionalProperties");
        for (name, v) in object {
            match properties.and_then(|p| p.get(name)) {
                Some(p) => errors.extend(check_schema(v, p, &format!("{at}.{name}"))),
                None if extra == Some(&Value::Bool(false)) => {
                    errors.push(format!("{at}.{name}: not expected"));
                }
                None => {
                    if let Some(e) = extra.filter(|e| e.is_object()) {
                        errors.extend(check_schema(v, e, &format!("{at}.{name}")));
                    }
                }
            }
        }
    }
    errors
}

fn is_type(v: &Value, kind: &str) -> bool {
    match kind {
        "object" => v.is_object(),
        "array" => v.is_array(),
        "string" => v.is_string(),
        "integer" => v
            .as_f64()
            .is_some_and(|n| n.fract() == 0.0 && n.is_finite()),
        "number" => v.as_f64().is_some_and(f64::is_finite),
        "boolean" => v.is_boolean(),
        "null" => v.is_null(),
        _ => true,
    }
}

/// Whether `s` matches the pattern, for the forms a small matcher reads without a regex
/// library: anchored or not, literal characters, `.`, classes (`[a-z-]`, `\d`, `\w`, `\s`) with
/// `*`, `+`, `?` or `{n}`/`{n,m}`. `None` for any other pattern: it is passed on unchecked.
fn pattern_matches(pattern: &str, s: &str) -> Option<bool> {
    #[derive(Clone)]
    enum Atom {
        Any,
        Set(Vec<(char, char)>, bool),
    }
    let mut atoms: Vec<(Atom, usize, usize)> = Vec::new();
    let p: Vec<char> = pattern.chars().collect();
    let (mut i, mut end) = (0, p.len());
    let anchored_start = p.first() == Some(&'^');
    if anchored_start {
        i = 1;
    }
    let anchored_end = end > i && p[end - 1] == '$' && (end < 2 || p[end - 2] != '\\');
    if anchored_end {
        end -= 1;
    }
    let class = |c: char| -> Option<Vec<(char, char)>> {
        match c {
            'd' => Some(vec![('0', '9')]),
            'w' => Some(vec![('a', 'z'), ('A', 'Z'), ('0', '9'), ('_', '_')]),
            's' => Some(vec![(' ', ' '), ('\t', '\t'), ('\n', '\n'), ('\r', '\r')]),
            _ => None,
        }
    };
    while i < end {
        let atom = match p[i] {
            '.' => {
                i += 1;
                Atom::Any
            }
            '\\' if i + 1 < end => {
                let c = p[i + 1];
                i += 2;
                match class(c) {
                    Some(ranges) => Atom::Set(ranges, false),
                    None if "\\.^$|?*+()[]{}/-".contains(c) => Atom::Set(vec![(c, c)], false),
                    None => return None,
                }
            }
            '[' => {
                let mut j = i + 1;
                let negated = p.get(j) == Some(&'^');
                if negated {
                    j += 1;
                }
                let mut ranges = Vec::new();
                while j < end && p[j] != ']' {
                    let c = if p[j] == '\\' && j + 1 < end {
                        j += 1;
                        if let Some(r) = class(p[j]) {
                            ranges.extend(r);
                            j += 1;
                            continue;
                        }
                        p[j]
                    } else {
                        p[j]
                    };
                    if j + 2 < end && p[j + 1] == '-' && p[j + 2] != ']' {
                        ranges.push((c, p[j + 2]));
                        j += 3;
                    } else {
                        ranges.push((c, c));
                        j += 1;
                    }
                }
                if j >= end {
                    return None;
                }
                i = j + 1;
                Atom::Set(ranges, negated)
            }
            '(' | ')' | '|' | '{' | '}' | '*' | '+' | '?' | '^' | '$' => return None,
            c => {
                i += 1;
                Atom::Set(vec![(c, c)], false)
            }
        };
        let (min, max) = match p.get(i).filter(|_| i < end) {
            Some('*') => {
                i += 1;
                (0, usize::MAX)
            }
            Some('+') => {
                i += 1;
                (1, usize::MAX)
            }
            Some('?') => {
                i += 1;
                (0, 1)
            }
            Some('{') => {
                let close = p[i..end].iter().position(|c| *c == '}')? + i;
                let inner: String = p[i + 1..close].iter().collect();
                i = close + 1;
                match inner.split_once(',') {
                    None => {
                        let n = inner.parse().ok()?;
                        (n, n)
                    }
                    Some((a, "")) => (a.parse().ok()?, usize::MAX),
                    Some((a, b)) => (a.parse().ok()?, b.parse().ok()?),
                }
            }
            _ => (1, 1),
        };
        atoms.push((atom, min, max));
    }
    let text: Vec<char> = s.chars().collect();
    let hits = |atom: &Atom, c: char| match atom {
        Atom::Any => c != '\n',
        Atom::Set(ranges, negated) => ranges.iter().any(|(a, b)| *a <= c && c <= *b) != *negated,
    };
    // Backtracking over the atoms; patterns here are short.
    fn matches(
        atoms: &[(Atom, usize, usize)],
        text: &[char],
        at: usize,
        to_end: bool,
        hits: &dyn Fn(&Atom, char) -> bool,
    ) -> bool {
        let Some(((atom, min, max), rest)) = atoms.split_first() else {
            return !to_end || at == text.len();
        };
        let mut n = 0;
        while n < *min {
            if at + n >= text.len() || !hits(atom, text[at + n]) {
                return false;
            }
            n += 1;
        }
        loop {
            if matches(rest, text, at + n, to_end, hits) {
                return true;
            }
            if n >= *max || at + n >= text.len() || !hits(atom, text[at + n]) {
                return false;
            }
            n += 1;
        }
    }
    let starts: Vec<usize> = if anchored_start {
        vec![0]
    } else {
        (0..=text.len()).collect()
    };
    Some(
        starts
            .into_iter()
            .any(|start| matches(&atoms, &text, start, anchored_end, &hits)),
    )
}

/// A number as JavaScript writes it (2, 7.5): the same text in every SDK.
fn js_number(f: f64) -> String {
    if f.fract() == 0.0 && f.abs() < 1e21 {
        format!("{f:.0}")
    } else {
        format!("{f}")
    }
}

/// JSON with object keys sorted and numbers as JavaScript writes them, so equal arguments hash
/// alike in every SDK.
fn canonical(v: &Value) -> String {
    match v {
        Value::Array(a) => format!(
            "[{}]",
            a.iter().map(canonical).collect::<Vec<_>>().join(",")
        ),
        Value::Object(o) => {
            let mut keys: Vec<&String> = o.keys().collect();
            keys.sort();
            let parts: Vec<String> = keys
                .into_iter()
                .map(|k| format!("{}:{}", Value::String(k.clone()), canonical(&o[k])))
                .collect();
            format!("{{{}}}", parts.join(","))
        }
        Value::Number(n) => n.as_f64().map_or_else(|| n.to_string(), js_number),
        other => other.to_string(),
    }
}

fn digest(parts: &[&str]) -> String {
    let mut h = Sha256::new();
    for p in parts {
        h.update(p.as_bytes());
        h.update([0]);
    }
    hex::encode(h.finalize())[..32].to_owned()
}

/// The command ID of a tool call: the same for a retried call ([`Once`]), else new; the same in
/// every SDK, so an app may move between languages.
pub(crate) fn command_id_of(tool: &McpTool, args: &Map<String, Value>, now: Timestamp) -> String {
    match tool.once {
        Once::Field => {
            let id = match args.get(REQUEST_ID) {
                Some(Value::String(s)) => s.clone(),
                Some(other) => other.to_string(),
                None => "undefined".into(),
            };
            format!("mcp-{}", digest(&[&tool.name, &id]))
        }
        Once::Args => {
            let mut data = args.clone();
            data.remove(REQUEST_ID);
            let day = now.to_string()[..10].to_owned();
            format!(
                "mcp-{}",
                digest(&[&tool.name, &canonical(&Value::Object(data)), &day])
            )
        }
        Once::None => crate::context::random_id(),
    }
}

/// The command ID [`command_id_of`] gives, at `now_ms`: for the tests that hold every SDK to the
/// same IDs.
#[doc(hidden)]
pub fn __mcp_command_id(tool: &McpTool, args: &Value, now_ms: i64) -> String {
    command_id_of(
        tool,
        args.as_object().unwrap_or(&Map::new()),
        Timestamp(now_ms),
    )
}

fn answer(structured: Value, text: Option<String>) -> Value {
    let text = text.unwrap_or_else(|| structured.to_string());
    json!({ "content": [{ "type": "text", "text": text }], "structuredContent": structured })
}

fn refusal(code: &str, message: &str) -> Value {
    json!({
        "content": [{ "type": "text", "text": format!("{code}: {message}") }],
        "structuredContent": { "code": code, "message": message },
        "isError": true,
    })
}

fn events_answer(events: &[StoredEvent]) -> Value {
    let listed: Vec<Value> = events
        .iter()
        .map(|e| {
            let mut entry = json!({ "type": e.event_type, "aggregateType": e.aggregate_type, "aggregateId": e.aggregate_id, "data": e.data });
            if !e.redacted.is_empty() {
                entry["redacted"] = json!(e.redacted);
            }
            entry
        })
        .collect();
    answer(
        json!({ "committed": true, "events": listed, "position": events.last().map(|e| e.position) }),
        None,
    )
}

/// Who calls: the client (from `initialize`) and the person's request context.
#[derive(Clone, Default)]
pub struct Caller {
    pub(crate) client: Option<String>,
    pub(crate) context: RequestContext,
}

struct ServerInner {
    tools: Vec<McpTool>,
    kernable: Option<Kernable>,
    settings: Mcp,
    name: String,
    version: String,
    sessions: Mutex<HashMap<String, Option<String>>>,
    address: Mutex<Option<std::net::SocketAddr>>,
    stop: Notify,
}

/// The protocol: answers JSON-RPC messages with an app's tools ([`crate::AppHandle::mcp`]); the
/// transports call [`McpServer::handle`].
#[derive(Clone)]
pub struct McpServer {
    inner: Arc<ServerInner>,
}

impl McpServer {
    /// A server of `tools` for `kernable` (None: answers what needs no kernel only).
    pub fn new(
        kernable: Option<Kernable>,
        settings: Mcp,
        tools: Vec<McpTool>,
        name: &str,
        version: &str,
    ) -> McpServer {
        McpServer {
            inner: Arc::new(ServerInner {
                tools,
                kernable,
                settings,
                name: name.to_owned(),
                version: version.to_owned(),
                sessions: Mutex::default(),
                address: Mutex::default(),
                stop: Notify::new(),
            }),
        }
    }

    /// The tools it offers.
    pub fn tools(&self) -> &[McpTool] {
        &self.inner.tools
    }

    /// Where it serves, for the app's overview: `stdio`, or the HTTP endpoint's URL.
    pub fn where_(&self) -> String {
        let s = &self.inner.settings;
        if s.stdio {
            return "stdio".into();
        }
        let port = self
            .inner
            .address
            .lock()
            .unwrap()
            .map_or(s.port, |a| a.port());
        let host = if s.host.contains(':') {
            format!("[{}]", s.host)
        } else {
            s.host.clone()
        };
        format!("http://{host}:{port}{}", s.path)
    }

    /// Starts the transport in a task of its own; HTTP: listening once it returns. `closed` is
    /// called when stdin ends (the agent is gone).
    pub(crate) async fn start(&self, closed: impl Fn() + Send + 'static) -> Result<(), Error> {
        if self.inner.settings.stdio {
            let server = self.clone();
            let caller = Caller {
                client: None,
                context: self.inner.settings.context.clone(),
            };
            tokio::spawn(async move {
                let out = Arc::new(tokio::sync::Mutex::new(tokio::io::stdout()));
                let caller = Arc::new(tokio::sync::Mutex::new(caller));
                let mut lines = BufReader::new(tokio::io::stdin()).lines();
                while let Ok(Some(line)) = lines.next_line().await {
                    if line.trim().is_empty() {
                        continue;
                    }
                    let (server, out, caller) =
                        (server.clone(), Arc::clone(&out), Arc::clone(&caller));
                    tokio::spawn(async move {
                        let reply = server.receive(&line, &caller).await;
                        if let Some(reply) = reply {
                            let mut out = out.lock().await;
                            let _ = out.write_all(format!("{reply}\n").as_bytes()).await;
                            let _ = out.flush().await;
                        }
                    });
                }
                closed();
            });
            return Ok(());
        }
        let s = &self.inner.settings;
        let listener = TcpListener::bind((s.host.as_str(), s.port))
            .await
            .map_err(|e| Error::Config(format!("MCP: {}:{}: {e}", s.host, s.port)))?;
        *self.inner.address.lock().unwrap() = listener.local_addr().ok();
        let server = self.clone();
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    () = server.inner.stop.notified() => return,
                    accepted = listener.accept() => {
                        let Ok((stream, _)) = accepted else { continue };
                        let server = server.clone();
                        tokio::spawn(async move { server.connection(stream).await });
                    }
                }
            }
        });
        Ok(())
    }

    /// Stops the HTTP server (stdio ends with the process).
    pub(crate) fn stop(&self) {
        self.inner.stop.notify_one();
    }

    async fn receive(&self, text: &str, caller: &tokio::sync::Mutex<Caller>) -> Option<Value> {
        let message: Value = match serde_json::from_str(text) {
            Ok(m) => m,
            Err(_) => {
                return Some(
                    json!({ "jsonrpc": "2.0", "id": null, "error": { "code": -32700, "message": "not JSON" } }),
                );
            }
        };
        if !message.is_object() {
            return Some(
                json!({ "jsonrpc": "2.0", "id": null, "error": { "code": -32600, "message": "one JSON-RPC message per request (no batches)" } }),
            );
        }
        let mut c = caller.lock().await.clone();
        let reply = self.handle(&message, &mut c).await;
        if c.client.is_some() {
            caller.lock().await.client = c.client;
        }
        reply
    }

    /// Answers one JSON-RPC message; `None` for a notification or a response.
    pub async fn handle(&self, message: &Value, caller: &mut Caller) -> Option<Value> {
        let method = message.get("method")?.as_str()?;
        let id = message.get("id").filter(|id| !id.is_null())?.clone();
        let empty = Value::Object(Map::new());
        let params = message.get("params").unwrap_or(&empty);
        let reply = |result: Value| Some(json!({ "jsonrpc": "2.0", "id": id, "result": result }));
        let fail = |code: i32, text: String| {
            Some(json!({ "jsonrpc": "2.0", "id": id, "error": { "code": code, "message": text } }))
        };
        match method {
            "initialize" => {
                let asked = params
                    .get("protocolVersion")
                    .and_then(Value::as_str)
                    .unwrap_or("");
                if let Some(name) = params.pointer("/clientInfo/name").and_then(Value::as_str)
                    && !name.is_empty()
                {
                    caller.client = Some(
                        match params
                            .pointer("/clientInfo/version")
                            .and_then(Value::as_str)
                        {
                            Some(v) if !v.is_empty() => format!("{name} {v}"),
                            _ => name.to_owned(),
                        },
                    );
                }
                let version = if MCP_VERSIONS.contains(&asked) {
                    asked
                } else {
                    MCP_VERSIONS[0]
                };
                let mut result = json!({
                    "protocolVersion": version,
                    "capabilities": { "tools": { "listChanged": false } },
                    "serverInfo": { "name": self.inner.name, "version": self.inner.version },
                });
                if let Some(i) = &self.inner.settings.instructions {
                    result["instructions"] = json!(i);
                }
                reply(result)
            }
            "ping" => reply(json!({})),
            "tools/list" => {
                let tools: Vec<Value> = self
                    .inner
                    .tools
                    .iter()
                    .map(|t| {
                        let mut entry = Map::new();
                        entry.insert("name".into(), json!(t.name));
                        if let Some(title) = &t.title {
                            entry.insert("title".into(), json!(title));
                        }
                        entry.insert("description".into(), json!(t.description));
                        entry.insert("inputSchema".into(), t.input_schema.clone());
                        if let Some(o) = &t.output_schema {
                            entry.insert("outputSchema".into(), o.clone());
                        }
                        entry.insert("annotations".into(), t.annotations.clone());
                        Value::Object(entry)
                    })
                    .collect();
                reply(json!({ "tools": tools }))
            }
            "tools/call" => {
                let name = params.get("name").and_then(Value::as_str);
                let Some(tool) = name.and_then(|n| self.inner.tools.iter().find(|t| t.name == n))
                else {
                    return fail(
                        -32602,
                        format!("no tool {}", params.get("name").unwrap_or(&Value::Null)),
                    );
                };
                let args = match params.get("arguments") {
                    None | Some(Value::Null) => Map::new(),
                    Some(Value::Object(a)) => a.clone(),
                    Some(_) => {
                        return reply(refusal("invalid_input", "the arguments are an object"));
                    }
                };
                reply(self.call(tool, args, caller).await)
            }
            other => fail(-32601, format!("no method {other}")),
        }
    }

    /// Runs a tool: checks the input, then submits the command (or holds it for approval) or
    /// asks the query.
    async fn call(&self, tool: &McpTool, args: Map<String, Value>, caller: &Caller) -> Value {
        let errors = check_schema(&Value::Object(args.clone()), &tool.input_schema, "input");
        if !errors.is_empty() {
            return refusal("invalid_input", &errors.join("; "));
        }
        let Some(kernable) = &self.inner.kernable else {
            return refusal("unavailable", "no kernel");
        };
        let mut context = self.inner.settings.context.clone();
        let who = &caller.context;
        for (to, from) in [
            (&mut context.sender_tenant, &who.sender_tenant),
            (&mut context.sender_identity, &who.sender_identity),
            (&mut context.sender_account, &who.sender_account),
            (&mut context.sender_session, &who.sender_session),
            (&mut context.on_behalf_of, &who.on_behalf_of),
            (&mut context.correlation_id, &who.correlation_id),
            (&mut context.trace_id, &who.trace_id),
        ] {
            if !from.is_empty() {
                to.clone_from(from);
            }
        }
        context.attributes.extend(who.attributes.clone());
        context
            .attributes
            .insert("mcp.tool".into(), tool.name.clone());
        if let Some(client) = &caller.client {
            context
                .attributes
                .insert("mcp.client".into(), client.clone());
        }
        // The call runs in the person's tenant, if their context names one; else in the client's.
        let tenant = Some(context.sender_tenant.clone()).filter(|t| !t.is_empty());
        let in_tenant = |q: Query| match &tenant {
            Some(t) => q.tenant(t.clone()),
            None => q,
        };
        let submit_in = |s: Submit| match &tenant {
            Some(t) => s.tenant(t.clone()),
            None => s,
        };
        let failed = |e: Error| match e {
            Error::NotSettled(events) => events_answer(&events),
            Error::Rejected(r) => refusal(&r.code, &r.message),
            Error::Status(s) => refusal("unavailable", s.message()),
            other => refusal("unavailable", &other.to_string()),
        };
        let approvals = &self.inner.settings.approvals;
        if tool.kind == "approval" {
            let id = args
                .get("approval_id")
                .and_then(Value::as_str)
                .unwrap_or("");
            let row: Result<Value, Error> = kernable
                .query(in_tenant(
                    Query::new(approvals, "GetApproval")
                        .data(json!({ "id": id }))
                        .context(context),
                ))
                .await;
            return match row {
                Ok(Value::Object(row)) => answer(Value::Object(row), None),
                Ok(_) => refusal("not_found", &format!("no approval {id}")),
                Err(e) => failed(e),
            };
        }
        let mut data = args.clone();
        data.remove(REQUEST_ID);
        let data = Value::Object(data);
        if tool.kind == "query" {
            let answered: Result<Value, Error> = kernable
                .query(
                    Query::new(&tool.domain, &tool.tool_type)
                        .data(&data)
                        .context(context),
                )
                .await;
            return match answered {
                Ok(Value::Object(o)) => answer(Value::Object(o), None),
                Ok(other) => answer(json!({ "result": other }), None),
                Err(e) => failed(e),
            };
        }
        let command_id = command_id_of(tool, &args, Timestamp::now());
        let aggregate_type = tool.aggregate_type.clone().unwrap_or_default();
        let aggregate_id = if let Some(f) = &tool.tool.aggregate_id {
            f(&data)
        } else if let Some(field) = &tool.tool.aggregate_id_field {
            data.get(field)
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_owned()
        } else if let Some(id) = data
            .get("id")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
        {
            id.to_owned()
        } else {
            format!(
                "{aggregate_type}-{}",
                &command_id.trim_start_matches("mcp-")[..16.min(command_id.len())]
            )
        };
        if aggregate_id.is_empty() {
            return refusal("invalid_input", "the input names no aggregate (its ID)");
        }
        if let Some(reason) = tool.tool.approval.as_ref().and_then(|f| f(&data)) {
            let held = json!({ "domain": tool.domain, "aggregateType": aggregate_type, "aggregateId": aggregate_id,
                               "type": tool.tool_type, "data": data, "id": command_id });
            let id = format!("a-{}", &command_id.trim_start_matches("mcp-")[..24]);
            let outcome = kernable
                .submit(submit_in(
                    Submit::new(approvals, "approval", &id, "Request")
                        .data(json!({ "tool": tool.name, "reason": reason, "command": held }))
                        .id(format!("{command_id}-approval"))
                        .context(context),
                ))
                .await;
            return match outcome {
                Ok(Outcome::Rejected(r)) if r.code != "approval_exists" => {
                    refusal(&r.code, &r.message)
                }
                Ok(_) => answer(
                    json!({ "approval_id": id, "state": "pending", "reason": reason }),
                    Some(format!(
                        "Not carried out yet: {reason}. A person has to approve it. Approval ID: {id}. Ask {APPROVAL_TOOL} with this ID how it stands; do not call the tool again for it."
                    )),
                ),
                Err(e) => failed(e),
            };
        }
        match kernable
            .submit(
                Submit::new(
                    &tool.domain,
                    &aggregate_type,
                    &aggregate_id,
                    &tool.tool_type,
                )
                .data(&data)
                .id(command_id)
                .context(context),
            )
            .await
        {
            Ok(Outcome::Committed(events)) => events_answer(&events),
            Ok(Outcome::Rejected(r)) => refusal(&r.code, &r.message),
            Err(e) => failed(e),
        }
    }

    /// One HTTP/1.1 connection: requests one after another (keep-alive), JSON answers only (no
    /// server-sent stream).
    async fn connection(&self, stream: tokio::net::TcpStream) {
        let (read, mut write) = stream.into_split();
        let mut reader = BufReader::new(read);
        loop {
            let Some(request) = read_request(&mut reader).await else {
                return;
            };
            let close = request
                .headers
                .get("connection")
                .is_some_and(|c| c.eq_ignore_ascii_case("close"));
            let (status, body, headers) = self.respond(request).await;
            let reason = match status {
                200 => "OK",
                202 => "Accepted",
                400 => "Bad Request",
                401 => "Unauthorized",
                403 => "Forbidden",
                404 => "Not Found",
                405 => "Method Not Allowed",
                413 => "Payload Too Large",
                _ => "Error",
            };
            let body = body.map(|b| b.to_string()).unwrap_or_default();
            let mut head = format!(
                "HTTP/1.1 {status} {reason}\r\ncontent-length: {}\r\n",
                body.len()
            );
            if !body.is_empty() {
                head.push_str("content-type: application/json\r\n");
            }
            for (k, v) in headers {
                let _ = write!(head, "{k}: {v}\r\n");
            }
            if close {
                head.push_str("connection: close\r\n");
            }
            head.push_str("\r\n");
            if write.write_all(head.as_bytes()).await.is_err()
                || write.write_all(body.as_bytes()).await.is_err()
                || close
            {
                return;
            }
        }
    }

    async fn respond(&self, r: HttpRequest) -> (u16, Option<Value>, Vec<(&'static str, String)>) {
        let s = &self.inner.settings;
        let path = r.target.split('?').next().unwrap_or("");
        if path != s.path {
            return (404, Some(json!({ "error": "not found" })), vec![]);
        }
        // Against DNS rebinding: a browser's request comes with its origin, which must be allowed.
        if let Some(origin) = r.headers.get("origin")
            && !s.origins.contains(origin)
        {
            return (403, Some(json!({ "error": "origin not allowed" })), vec![]);
        }
        match r.method.as_str() {
            "POST" => {}
            "DELETE" => {
                if let Some(id) = r.headers.get("mcp-session-id") {
                    self.inner.sessions.lock().unwrap().remove(id);
                }
                return (200, None, vec![]);
            }
            _ => return (405, None, vec![("allow", "POST, DELETE".into())]),
        }
        if let Some(v) = r.headers.get("mcp-protocol-version")
            && !MCP_VERSIONS.contains(&v.as_str())
        {
            return (
                400,
                Some(json!({ "error": format!("protocol version {v} is not supported") })),
                vec![],
            );
        }
        if r.too_large {
            return (
                413,
                Some(json!({ "error": "the request is too large" })),
                vec![],
            );
        }
        let mut caller = Caller::default();
        if let Some(authenticate) = &s.authenticate {
            let request = McpRequest {
                method: r.method.clone(),
                path: r.target.clone(),
                headers: r.headers.clone(),
            };
            match authenticate(&request) {
                Some(who) => caller.context = who,
                None => return (401, Some(json!({ "error": "not authenticated" })), vec![]),
            }
        }
        let session = r.headers.get("mcp-session-id").cloned();
        if let Some(id) = &session {
            caller.client = self
                .inner
                .sessions
                .lock()
                .unwrap()
                .get(id)
                .cloned()
                .flatten();
        }
        let message: Value = match serde_json::from_slice(&r.body) {
            Ok(m) => m,
            Err(_) => {
                return (
                    400,
                    Some(
                        json!({ "jsonrpc": "2.0", "id": null, "error": { "code": -32700, "message": "not JSON" } }),
                    ),
                    vec![],
                );
            }
        };
        if !message.is_object() {
            return (
                400,
                Some(
                    json!({ "jsonrpc": "2.0", "id": null, "error": { "code": -32600, "message": "one JSON-RPC message per request (no batches)" } }),
                ),
                vec![],
            );
        }
        let reply = self.handle(&message, &mut caller).await;
        let mut headers = vec![];
        if message.get("method") == Some(&json!("initialize"))
            && reply.as_ref().is_some_and(|r| r.get("result").is_some())
        {
            let id = crate::context::random_id();
            let mut sessions = self.inner.sessions.lock().unwrap();
            // Sessions only name the client for the record; a few thousand at most are remembered.
            if sessions.len() >= 4096
                && let Some(any) = sessions.keys().next().cloned()
            {
                sessions.remove(&any);
            }
            sessions.insert(id.clone(), caller.client.clone());
            headers.push(("mcp-session-id", id));
        }
        match reply {
            Some(reply) => (200, Some(reply), headers),
            None => (202, None, headers),
        }
    }
}

struct HttpRequest {
    method: String,
    target: String,
    headers: BTreeMap<String, String>,
    body: Vec<u8>,
    too_large: bool,
}

const MAX_BODY: usize = 4 * 1024 * 1024;

/// Reads one request: its line, headers and body (by `content-length`, or chunked). `None` when
/// the connection ends or the request cannot be read.
async fn read_request<R: tokio::io::AsyncRead + Unpin>(
    reader: &mut BufReader<R>,
) -> Option<HttpRequest> {
    let mut line = String::new();
    loop {
        line.clear();
        if reader.read_line(&mut line).await.ok()? == 0 {
            return None;
        }
        if !line.trim().is_empty() {
            break;
        }
    }
    let mut parts = line.split_whitespace();
    let (method, target) = (parts.next()?.to_owned(), parts.next()?.to_owned());
    let mut headers = BTreeMap::new();
    loop {
        line.clear();
        if reader.read_line(&mut line).await.ok()? == 0 {
            return None;
        }
        let header = line.trim_end();
        if header.is_empty() {
            break;
        }
        if headers.len() > 100 {
            return None;
        }
        let (name, value) = header.split_once(':')?;
        headers.insert(name.trim().to_ascii_lowercase(), value.trim().to_owned());
    }
    let mut body = Vec::new();
    let mut too_large = false;
    if headers
        .get("transfer-encoding")
        .is_some_and(|t| t.eq_ignore_ascii_case("chunked"))
    {
        loop {
            line.clear();
            reader.read_line(&mut line).await.ok()?;
            let size = usize::from_str_radix(line.trim().split(';').next()?, 16).ok()?;
            if size == 0 {
                // The trailers, up to the empty line.
                loop {
                    line.clear();
                    if reader.read_line(&mut line).await.ok()? == 0 || line.trim().is_empty() {
                        break;
                    }
                }
                break;
            }
            if body.len() + size > MAX_BODY {
                return None;
            }
            let mut chunk = vec![0; size + 2];
            reader.read_exact(&mut chunk).await.ok()?;
            body.extend_from_slice(&chunk[..size]);
        }
    } else if let Some(length) = headers.get("content-length") {
        let length: usize = length.parse().ok()?;
        if length > MAX_BODY {
            too_large = true;
            // Read and drop it, so the connection stays usable.
            let mut left = length;
            let mut buf = [0u8; 8192];
            while left > 0 {
                let n = reader.read(&mut buf[..left.min(8192)]).await.ok()?;
                if n == 0 {
                    return None;
                }
                left -= n;
            }
        } else {
            body = vec![0; length];
            reader.read_exact(&mut body).await.ok()?;
        }
    }
    Some(HttpRequest {
        method,
        target,
        headers,
        body,
        too_large,
    })
}

// --- Approvals ---------------------------------------------------------------------------------

/// Who asked for a held call, as their request named them: the approved command runs so.
fn requester(r: &RequestContext) -> Value {
    let or_null = |s: &str| if s.is_empty() { Value::Null } else { json!(s) };
    let mut as_ = json!({
        "tenant": or_null(&r.sender_tenant), "identity": or_null(&r.sender_identity),
        "account": or_null(&r.sender_account), "session": or_null(&r.sender_session),
    });
    if r.bypass_authorization {
        as_["bypass"] = json!(true);
    }
    as_
}

#[derive(Clone, Default, Serialize, Deserialize)]
struct ApprovalState {
    state: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    command: Option<Value>,
    /// Who asked for it (as their request named them: the approved command runs so), and
    /// through which tool.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    r#as: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    tool: Option<Value>,
}

/// The approvals of an app's MCP tools ([`Tool::approval`]), as a domain of their own (default
/// `mcp`): the aggregate `approval` (`Request`, `Approve`, `Decline`, `Finish`), the read model
/// `<name>-approvals` (`GetApproval {id}`, `ListApprovals {state}`) and the reactor
/// `<name>-runner`, which carries out an approved command (with its own command ID, so once) as
/// the person who asked for it (their tenant, identity, account and session, as their request
/// named them: a middleware decides it as theirs, and refuses it if their session ended
/// meanwhile), and records how it went (the approver in `attributes["<name>.approved_by"]`). The
/// view keeps each tenant's approvals apart. An app adds it when a tool asks for approval. The
/// held command's data is kept in the vault and erased once it is carried out or declined: the
/// command itself then holds it. Your middleware decides who may approve (`<name>.Approve`), and the approver also
/// needs `<name>.Finish`: the runner records how it went in their name.
pub fn approvals_domain(name: &str) -> Domain {
    let d = domain(name);
    let subject = {
        let name = name.to_owned();
        move |_: &Value, id: &str| format!("{name}-approval:{id}")
    };
    d.event("ApprovalRequested", 1)
        .personal(&["command"], subject.clone());
    d.event("ApprovalGranted", 1)
        .personal(&["command"], subject.clone());
    d.event("ApprovalClosed", 1).erases(subject);
    let a = d.aggregate(
        "approval",
        ApprovalState {
            state: "none".into(),
            ..ApprovalState::default()
        },
    );
    a.apply(
        "ApprovalRequested",
        |s: &mut ApprovalState, data: Value, _, _| {
            *s = ApprovalState {
                state: "pending".into(),
                command: data.get("command").cloned(),
                r#as: data.get("as").cloned(),
                tool: data.get("tool").cloned(),
            };
        },
    );
    a.apply(
        "ApprovalGranted",
        |s: &mut ApprovalState, _: Value, _, _| s.state = "granted".into(),
    );
    a.apply(
        "ApprovalDeclined",
        |s: &mut ApprovalState, _: Value, _, _| s.state = "declined".into(),
    );
    a.apply(
        "ApprovalCarriedOut",
        |s: &mut ApprovalState, _: Value, _, _| s.state = "done".into(),
    );
    a.apply("ApprovalClosed", |s: &mut ApprovalState, _: Value, _, _| {
        s.command = None
    });
    let undecided = |s: &ApprovalState| -> Result<(), Rejected> {
        match s.state.as_str() {
            "none" => Err(Rejected::new("no such approval").code("not_found")),
            "pending" => Ok(()),
            _ => Err(Rejected::new("this approval is decided already").code("decided")),
        }
    };
    let by = |ctx: &crate::CommandContext| {
        Some(ctx.request.sender_identity.clone()).filter(|s| !s.is_empty())
    };
    a.command("Request", move |s: &ApprovalState, data: Value, _, ctx| {
        if s.state != "none" {
            return Err(Rejected::new("this approval exists already").code("approval_exists"));
        }
        Ok(vec![crate::NewEvent::new(
            "ApprovalRequested",
            json!({
                "tool": data["tool"], "reason": data["reason"], "command": data["command"], "by": by(ctx),
                "as": requester(&ctx.request),
            }),
        )])
    });
    a.command("Approve", move |s: &ApprovalState, data: Value, _, ctx| {
        undecided(s)?;
        Ok(vec![crate::NewEvent::new(
            "ApprovalGranted",
            json!({
                "by": by(ctx), "note": data.get("note"), "command": s.command,
                "requested_as": s.r#as.clone().unwrap_or(Value::Null), "tool": s.tool,
            }),
        )])
    });
    a.command("Decline", move |s: &ApprovalState, data: Value, _, ctx| {
        undecided(s)?;
        Ok(vec![
            crate::NewEvent::new(
                "ApprovalDeclined",
                json!({ "by": by(ctx), "note": data.get("note") }),
            ),
            crate::NewEvent::new("ApprovalClosed", json!({})),
        ])
    });
    a.command("Finish", |s: &ApprovalState, data: Value, _, _| {
        if s.state != "granted" {
            return Err(Rejected::new("this approval is not granted").code("not_granted"));
        }
        Ok(vec![
            crate::NewEvent::new("ApprovalCarriedOut", data),
            crate::NewEvent::new("ApprovalClosed", json!({})),
        ])
    });

    // Per tenant: each row with its tenant.
    type Rows = Arc<Mutex<Vec<(String, Value)>>>;
    let rows: Rows = Arc::default();
    let view = d.read_model(&format!("{name}-approvals"));
    let update = |rows: &Rows, tenant: &str, id: &str, f: &dyn Fn(&mut Map<String, Value>)| {
        if let Some((_, Value::Object(row))) = rows
            .lock()
            .unwrap()
            .iter_mut()
            .find(|(t, r)| t == tenant && r["id"] == id)
        {
            f(row);
        }
    };
    let r = Arc::clone(&rows);
    view.on("ApprovalRequested", move |data: Value, evt, _| {
        let r = Arc::clone(&r);
        async move {
            let mut rows = r.lock().unwrap();
            rows.retain(|(t, row)| t != &evt.tenant || row["id"] != evt.aggregate_id.as_str());
            rows.push((evt.tenant.clone(), json!({
                "id": evt.aggregate_id, "state": "pending", "tool": data["tool"], "reason": data["reason"],
                "requested_by": data["by"], "requested_at": evt.created_at.to_string(),
                "decided_by": null, "note": null, "result": null,
            })));
            Ok(())
        }
    });
    for (event, state) in [
        ("ApprovalGranted", "approved"),
        ("ApprovalDeclined", "declined"),
    ] {
        let r = Arc::clone(&rows);
        view.on(event, move |data: Value, evt, _| {
            let r = Arc::clone(&r);
            async move {
                update(&r, &evt.tenant, &evt.aggregate_id, &|row| {
                    row.insert("state".into(), json!(state));
                    row.insert(
                        "decided_by".into(),
                        data.get("by").cloned().unwrap_or(Value::Null),
                    );
                    row.insert(
                        "note".into(),
                        data.get("note").cloned().unwrap_or(Value::Null),
                    );
                });
                Ok(())
            }
        });
    }
    let r = Arc::clone(&rows);
    view.on("ApprovalCarriedOut", move |data: Value, evt, _| {
        let r = Arc::clone(&r);
        async move {
            let committed = data.get("committed") == Some(&Value::Bool(true));
            update(&r, &evt.tenant, &evt.aggregate_id, &|row| {
                row.insert(
                    "state".into(),
                    json!(if committed { "carried_out" } else { "failed" }),
                );
                row.insert("result".into(), data.clone());
            });
            Ok(())
        }
    });
    let r = Arc::clone(&rows);
    view.query("GetApproval", move |data: Value, qry, _| {
        let r = Arc::clone(&r);
        async move {
            let id = data
                .get("id")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_owned();
            let rows = r.lock().unwrap();
            Ok(rows
                .iter()
                .find(|(t, row)| *t == qry.tenant && row["id"] == id.as_str())
                .map(|(_, row)| row.clone())
                .unwrap_or(Value::Null))
        }
    });
    let r = Arc::clone(&rows);
    view.query("ListApprovals", move |data: Value, qry, _| {
        let r = Arc::clone(&r);
        async move {
            let state = data.get("state").and_then(Value::as_str).map(str::to_owned);
            let rows = r.lock().unwrap();
            Ok(Value::Array(
                rows.iter()
                    .filter(|(t, row)| {
                        *t == qry.tenant && state.as_deref().is_none_or(|s| row["state"] == s)
                    })
                    .map(|(_, row)| row.clone())
                    .collect(),
            ))
        }
    });

    let runner = d.reactor(&format!("{name}-runner"));
    let domain_name = name.to_owned();
    runner.on("ApprovalGranted", move |data: Value, evt, ctx| {
        let domain_name = domain_name.clone();
        async move {
            let Some(held) = data.get("command").filter(|c| c.is_object()).cloned() else {
                return Ok(()); // erased before it ran: nothing left to do
            };
            let text = |k: &str| held.get(k).and_then(Value::as_str).unwrap_or("").to_owned();
            // As the person who asked for it (the agent worked for them); the approver is on
            // record.
            let mut context = ctx.follow();
            context
                .attributes
                .insert(format!("{domain_name}.approval"), evt.aggregate_id.clone());
            if let Some(by) = data
                .get("by")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
            {
                context
                    .attributes
                    .insert(format!("{domain_name}.approved_by"), by.to_owned());
            }
            if let Some(tool) = data
                .get("tool")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
            {
                context
                    .attributes
                    .insert("mcp.tool".into(), tool.to_owned());
            }
            if let Some(as_) = data.get("requested_as").filter(|v| v.is_object()) {
                let text = |k: &str| as_.get(k).and_then(Value::as_str).unwrap_or("").to_owned();
                context.sender_tenant = text("tenant");
                context.sender_identity = text("identity");
                context.sender_account = text("account");
                context.sender_session = text("session");
                context.on_behalf_of = String::new();
                context.bypass_authorization = as_.get("bypass") == Some(&Value::Bool(true));
            }
            let submitted = ctx
                .submit(
                    Submit::new(
                        &text("domain"),
                        &text("aggregateType"),
                        &text("aggregateId"),
                        &text("type"),
                    )
                    .data(held.get("data").cloned().unwrap_or(Value::Null))
                    .id(text("id"))
                    .context(context),
                )
                .await;
            let result = match submitted {
                Ok(events) => {
                    json!({ "committed": true, "position": events.last().map(|e| e.position) })
                }
                Err(Error::Rejected(r)) => {
                    json!({ "committed": false, "code": r.code, "message": r.message })
                }
                Err(e) => return Err(e.into()),
            };
            ctx.submit(
                Submit::new(&domain_name, "approval", &evt.aggregate_id, "Finish")
                    .data(result)
                    .id(format!("{}-finished", text("id"))),
            )
            .await?;
            Ok(())
        }
    });
    d
}

/// Who decides a held tool call ([`approve`], [`decline`]) and where: the person (their
/// `sender_identity`; your middleware decides who may), a note, the approvals' domain (default
/// `mcp`) and the approval's tenant (default the connection's).
#[derive(Clone, Default)]
pub struct ApprovalOptions {
    context: RequestContext,
    note: Option<String>,
    domain: Option<String>,
    tenant: Option<String>,
}

impl ApprovalOptions {
    /// The person who decides.
    pub fn new(context: RequestContext) -> ApprovalOptions {
        ApprovalOptions {
            context,
            ..ApprovalOptions::default()
        }
    }

    /// A note for the record and the model.
    pub fn note(mut self, note: impl Into<String>) -> ApprovalOptions {
        self.note = Some(note.into());
        self
    }

    /// The approvals' domain, if not `mcp`.
    pub fn domain(mut self, domain: impl Into<String>) -> ApprovalOptions {
        self.domain = Some(domain.into());
        self
    }

    /// The approval's tenant, if not the connection's.
    pub fn tenant(mut self, tenant: impl Into<String>) -> ApprovalOptions {
        self.tenant = Some(tenant.into());
        self
    }
}

/// A person approves a held tool call ([`Tool::approval`]): the command then runs. The outcome
/// is rejected (`decided`) if it was decided already.
pub async fn approve(
    kernable: &Kernable,
    id: &str,
    options: ApprovalOptions,
) -> Result<Outcome, Error> {
    decide(kernable, id, "Approve", options).await
}

/// A person declines a held tool call: it never runs. See [`approve`].
pub async fn decline(
    kernable: &Kernable,
    id: &str,
    options: ApprovalOptions,
) -> Result<Outcome, Error> {
    decide(kernable, id, "Decline", options).await
}

async fn decide(
    kernable: &Kernable,
    id: &str,
    command: &str,
    o: ApprovalOptions,
) -> Result<Outcome, Error> {
    let mut submit = Submit::new(
        o.domain.as_deref().unwrap_or("mcp"),
        "approval",
        id,
        command,
    )
    .data(json!({ "note": o.note }))
    .context(o.context);
    if let Some(tenant) = o.tenant {
        submit = submit.tenant(tenant);
    }
    kernable.submit(submit).await
}

// --- The kernel's events and process cases ----------------------------------------------------

const MAX_ROWS: usize = 200;

fn limit_of(n: &Value) -> usize {
    n.as_u64()
        .filter(|n| *n > 0)
        .map_or(50, |n| (n as usize).min(MAX_ROWS))
}

/// The ISO date of an argument (`2026-11-30` or `2026-11-30T08:00:00Z`) as ms since the epoch.
fn time_arg(v: &Value) -> Option<i64> {
    let s = v.as_str().filter(|s| !s.is_empty())?;
    let (date, time) = s.split_once('T').unwrap_or((s, "00:00:00"));
    let mut d = date.split('-').map(|p| p.parse::<i64>().ok());
    let (y, m, day) = (d.next()??, d.next()??, d.next()??);
    let time = time.trim_end_matches('Z');
    let mut t = time.split(':');
    let h: i64 = t.next().and_then(|p| p.parse().ok()).unwrap_or(0);
    let min: i64 = t.next().and_then(|p| p.parse().ok()).unwrap_or(0);
    let sec: f64 = t.next().and_then(|p| p.parse().ok()).unwrap_or(0.0);
    // Days from the civil date (Howard Hinnant's algorithm).
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe - 719_468;
    Some(days * 86_400_000 + h * 3_600_000 + min * 60_000 + (sec * 1000.0) as i64)
}

#[derive(Default)]
struct Index {
    events: BTreeMap<u64, (String, Value, i64)>, // position -> (tenant, row, at ms)
    by_aggregate: HashMap<String, Vec<u64>>,
    by_tenant: HashMap<String, Vec<u64>>,
    cases: HashMap<String, Vec<String>>,
}

/// The `kernable` read model: every event the app's key may read, in memory, with the vault's
/// values left out (`null`, named in `redacted`), answering `GetEvents` (one aggregate's
/// history), `FindEvents` (the tenant's events by type and time), `GetCase` and `ListCases`
/// (process cases, from their events). Each query is a query like any other: the kernel puts it
/// through the middleware, which decides per person (the kit: tenant, identity, permission;
/// `GetEvents` carries the aggregate as its target, so relations apply). Its tools come with MCP;
/// without a middleware they are offered only over stdio or on a loopback address unless allowed
/// ([`Mcp::allow`]`("kernable")`). It rebuilds from the first event on every start. `area`: the
/// tools' area, if they need allowing.
pub fn events_domain(area: Option<&str>) -> Domain {
    let d = domain("kernable");
    let index: Arc<Mutex<Index>> = Arc::default();
    let view = d.read_model("kernable-events").sealed();
    let i = Arc::clone(&index);
    view.on_raw("*", move |data: Value, evt, ctx| {
        let i = Arc::clone(&i);
        async move {
            let aggregate_type = format!("{}.{}", evt.domain, evt.aggregate_type);
            let mut row = json!({
                "position": evt.position, "type": format!("{}.{}", evt.domain, evt.event_type),
                "aggregateType": aggregate_type, "aggregateId": evt.aggregate_id, "data": data,
            });
            if !evt.redacted.is_empty() {
                row["redacted"] = json!(evt.redacted);
            }
            row["at"] = json!(evt.created_at.to_string());
            let by = ctx.request.sender_identity.clone();
            row["by"] = if by.is_empty() {
                Value::Null
            } else {
                json!(by)
            };
            let mut i = i.lock().unwrap();
            i.events.insert(
                evt.position,
                (evt.tenant.clone(), row, evt.created_at.millis()),
            );
            i.by_aggregate
                .entry(format!(
                    "{}|{aggregate_type}|{}",
                    evt.tenant, evt.aggregate_id
                ))
                .or_default()
                .push(evt.position);
            i.by_tenant
                .entry(evt.tenant.clone())
                .or_default()
                .push(evt.position);
            if evt.domain == "process" {
                let ids = i
                    .cases
                    .entry(format!("{}|{}", evt.tenant, evt.aggregate_type))
                    .or_default();
                if !ids.contains(&evt.aggregate_id) {
                    ids.push(evt.aggregate_id.clone());
                }
            }
            Ok(())
        }
    });
    let i = Arc::clone(&index);
    view.query("GetEvents", move |q: Value, qry, _| {
        let i = Arc::clone(&i);
        async move {
            let i = i.lock().unwrap();
            let key = format!(
                "{}|{}|{}",
                qry.tenant,
                q["aggregateType"].as_str().unwrap_or(""),
                q["aggregateId"].as_str().unwrap_or("")
            );
            let after = q["after"].as_u64().unwrap_or(0);
            let positions: Vec<u64> = i
                .by_aggregate
                .get(&key)
                .into_iter()
                .flatten()
                .copied()
                .filter(|p| *p > after)
                .collect();
            let page: Vec<Value> = positions
                .iter()
                .take(limit_of(&q["limit"]))
                .map(|p| i.events[p].1.clone())
                .collect();
            let mut out = json!({ "events": page });
            if positions.len() > page.len() {
                out["next"] = page.last().map_or(Value::Null, |r| r["position"].clone());
            }
            Ok(out)
        }
    });
    let i = Arc::clone(&index);
    view.query("FindEvents", move |q: Value, qry, _| {
        let i = Arc::clone(&i);
        async move {
            let i = i.lock().unwrap();
            let (since, until, limit) = (
                time_arg(&q["since"]),
                time_arg(&q["until"]),
                limit_of(&q["limit"]),
            );
            let before = q["before"].as_u64();
            let kind = q["type"].as_str().filter(|s| !s.is_empty());
            let aggregate_type = q["aggregateType"].as_str().filter(|s| !s.is_empty());
            let mut found: Vec<Value> = Vec::new();
            let mut next = None;
            for p in i.by_tenant.get(&qry.tenant).into_iter().flatten().rev() {
                let (_, row, at) = &i.events[p];
                if before.is_some_and(|b| *p >= b) {
                    continue;
                }
                let ty = row["type"].as_str().unwrap_or("");
                if let Some(k) = kind
                    && !(k == ty || (k.ends_with(".*") && ty.starts_with(&k[..k.len() - 1])))
                {
                    continue;
                }
                if aggregate_type.is_some_and(|a| a != row["aggregateType"]) {
                    continue;
                }
                if since.is_some_and(|s| *at < s) || until.is_some_and(|u| *at > u) {
                    continue;
                }
                if found.len() == limit {
                    next = found.last().map(|r| r["position"].clone());
                    break;
                }
                found.push(row.clone());
            }
            let mut out = json!({ "events": found });
            if let Some(n) = next {
                out["next"] = n;
            }
            Ok(out)
        }
    });
    fn case_of(i: &Index, tenant: &str, process: &str, case_id: &str) -> Option<Value> {
        let positions = i
            .by_aggregate
            .get(&format!("{tenant}|process.{process}|{case_id}"))?;
        let mut c = json!({
            "process": process, "caseId": case_id, "key": "", "state": "running", "step": null,
            "waitingUntil": null, "incident": null, "end": null, "startedAt": i.events[&positions[0]].1["at"],
            "endedAt": null, "steps": [],
        });
        for p in positions {
            let e = &i.events[p].1;
            let data = &e["data"];
            let text = |k: &str| data[k].as_str().unwrap_or("").to_owned();
            match e["type"].as_str().unwrap_or("") {
                "process.ProcessStarted" => c["key"] = json!(text("key")),
                "process.StepReached" => {
                    c["step"] = data["step"].clone();
                    c["waitingUntil"] = Value::Null;
                }
                "process.TimerSet" => {
                    c["waitingUntil"] = data["at"]
                        .as_i64()
                        .map_or(Value::Null, |at| json!(Timestamp(at).to_string()));
                }
                "process.StepCompleted" => {
                    let step = json!({ "step": text("step"), "outcome": text("outcome"), "next": data["next"].clone(), "at": e["at"] });
                    c["steps"].as_array_mut().unwrap().push(step);
                }
                "process.IncidentRaised" => {
                    c["state"] = json!("incident");
                    c["incident"] = json!({ "code": text("code"), "message": text("message") });
                }
                "process.IncidentResolved" => {
                    c["state"] = json!("running");
                    c["incident"] = Value::Null;
                }
                "process.CaseCancelled" => {
                    c["state"] = json!("cancelled");
                    c["end"] = data["end"].clone();
                }
                "process.ProcessEnded" => {
                    if c["state"] != "cancelled" {
                        c["state"] = json!("ended");
                    }
                    if data["end"].is_string() {
                        c["end"] = data["end"].clone();
                    }
                    c["endedAt"] = e["at"].clone();
                    c["step"] = Value::Null;
                    c["waitingUntil"] = Value::Null;
                }
                _ => {}
            }
        }
        Some(c)
    }
    let i = Arc::clone(&index);
    view.query("GetCase", move |q: Value, qry, _| {
        let i = Arc::clone(&i);
        async move {
            let (process, case_id) = (
                q["process"].as_str().unwrap_or(""),
                q["caseId"].as_str().unwrap_or(""),
            );
            let found = case_of(&i.lock().unwrap(), &qry.tenant, process, case_id);
            found.ok_or_else(|| {
                Rejected::new(format!("No case {case_id} of {process}"))
                    .code("not_found")
                    .into()
            })
        }
    });
    let i = Arc::clone(&index);
    view.query("ListCases", move |q: Value, qry, _| {
        let i = Arc::clone(&i);
        async move {
            let i = i.lock().unwrap();
            let process = q["process"].as_str().unwrap_or("");
            let mut found = Vec::new();
            for id in i
                .cases
                .get(&format!("{}|{process}", qry.tenant))
                .into_iter()
                .flatten()
                .rev()
            {
                let Some(mut c) = case_of(&i, &qry.tenant, process, id) else {
                    continue;
                };
                if q["key"]
                    .as_str()
                    .is_some_and(|k| !k.is_empty() && c["key"] != k)
                    || q["state"]
                        .as_str()
                        .is_some_and(|s| !s.is_empty() && c["state"] != s)
                {
                    continue;
                }
                c["steps"] = json!([]);
                found.push(c);
                if found.len() == limit_of(&q["limit"]) {
                    break;
                }
            }
            Ok(json!({ "cases": found }))
        }
    });

    let qualified =
        json!({ "type": "string", "description": "Qualified: domain.type, e.g. shop.order" });
    let limit = json!({ "type": "integer", "minimum": 1, "maximum": MAX_ROWS, "description": format!("At most this many (default 50, at most {MAX_ROWS})") });
    let process =
        json!({ "type": "string", "description": "The process, qualified: shop.fulfilment" });
    let tool = |description: &str, input: Value| {
        let t = Tool::new(description).input(input);
        match area {
            Some(a) => t.area(a),
            None => t,
        }
    };
    d.query("GetEvents")
        .target("@aggregateType", "aggregateId")
        .tool(tool(
            "The history of one aggregate (an order, a customer, ...): its events in order, when, and who sent the command behind each. Personal data is left out. Page on with after: next.",
            json!({ "type": "object", "properties": { "aggregateType": qualified, "aggregateId": { "type": "string" },
                    "after": { "type": "integer", "minimum": 0 }, "limit": limit }, "required": ["aggregateType", "aggregateId"], "additionalProperties": false }),
        ));
    d.query("FindEvents").tool(tool(
        "Searches the tenant's events, newest first: by type (shop.OrderPlaced, or shop.* for a domain), by aggregate type, by time (ISO dates). Personal data is left out. Page on with before: next.",
        json!({ "type": "object", "properties": { "type": { "type": "string" }, "aggregateType": qualified, "since": { "type": "string" },
                "until": { "type": "string" }, "before": { "type": "integer", "minimum": 0 }, "limit": limit }, "additionalProperties": false }),
    ));
    d.query("GetCase").tool(tool(
        "Where one business process case stands: its step, what it waits for (until when), an incident, the steps so far, and how it ended.",
        json!({ "type": "object", "properties": { "process": process, "caseId": { "type": "string", "description": "The case's ID: o1#1" } },
                "required": ["process", "caseId"], "additionalProperties": false }),
    ));
    d.query("ListCases").tool(tool(
        "A business process's cases, newest first: by key (what a case is about, e.g. an order's ID) or state (running, incident, ended, cancelled).",
        json!({ "type": "object", "properties": { "process": process, "key": { "type": "string" },
                "state": { "enum": ["running", "incident", "ended", "cancelled"] }, "limit": limit },
                "required": ["process"], "additionalProperties": false }),
    ));
    d
}

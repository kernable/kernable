"""MCP (Model Context Protocol): an app's commands and queries as tools for AI agents.

The protocol is implemented here (JSON-RPC 2.0 over stdio or Streamable HTTP), without an MCP
library: `initialize`, `ping`, `tools/list` and `tools/call`. Switched on per app
(`Kernable.app(mcp=Mcp(enabled=True))`, `KERNABLE_MCP`); only commands and queries declared with
a tool are offered:

    shop.command("Place").tool(
        description="Orders material from the supplier",
        input={"type": "object", "properties": {"sku": {"type": "string"}, "euros": {"type": "number"}},
               "required": ["sku", "euros"]},
        approval=lambda i: i["euros"] > 1000 and "orders over €1,000 need a person's approval",
    )
    k.app(service="shop", domains=[shop], mcp=Mcp(enabled=True, port=7700)).run()

Every call is a normal command or query, signed with the app's key; the agent's client is recorded
in its context's `attributes` (`mcp.client`, `mcp.tool`), the person in `sender_identity`, so
middleware decides as for any request.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import sys
import threading
import uuid
from dataclasses import dataclass, field, replace
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import TYPE_CHECKING, Any, Callable

if TYPE_CHECKING:
    from . import Domain, Kernable, Outcome, RequestContext

#: The MCP protocol versions this server speaks, newest first.
MCP_VERSIONS = ["2025-11-25", "2025-06-18", "2025-03-26"]
#: The tool the model asks how an approval stands.
APPROVAL_TOOL = "mcp_approval"
_REQUEST_ID = "request_id"
_TOOL_NAME = re.compile(r"^[A-Za-z0-9_-]{1,64}$")


@dataclass
class Tool:
    """A command or query offered to AI agents as an MCP tool, declared on the domain
    (`shop.command("Place").tool(description=...)`) or on the class (`tool = {"description": ...}`).
    Only what is declared is offered.

    `description`: what the tool does, for the model. `title`: a short name for people. `name`:
    default `<domain>_<type>` (letters, digits, `_` and `-`, up to 64). `input`: the input as a
    JSON Schema of an object (default: none); the SDK checks a call against it before anything is
    sent (`type`, `properties`, `required`, `additionalProperties`, `enum`, `const`, `minimum`,
    `maximum`, `minLength`, `maxLength`, `pattern`, `items`, `minItems`, `maxItems`). `output`:
    queries, the answer as a JSON Schema.

    Commands only: `once`, how a retried call stays one command: `"field"` (default; the input
    gets a `request_id` the model reuses when it retries), `"args"` (the same arguments on the same
    day, UTC, are the same command) or `"none"`. `aggregate`: the aggregate type, if more than one
    of the domain's aggregates handles the command. `aggregate_id`: the input field with the
    aggregate's ID, or a function of the input; default the input's `id`, else a new aggregate
    named after the command's ID. `approval(input)`: return a reason (or `True`) to hold the call
    for a person (see `approve`); it decides before the command runs, so hold only what a person
    may allow. `destructive`: a hint for clients. `area`: the tool needs allowing, offered only
    when the app allows its area (`Mcp.allow`): for tools that change who may do what (the kit's
    `kit.groups`, `kit.invitations`, `kit.memberships`) or that no middleware would check."""

    description: str
    title: str | None = None
    name: str | None = None
    input: dict | None = None
    output: dict | None = None
    once: str | None = None
    aggregate: str | None = None
    aggregate_id: str | Callable[[dict], str] | None = None
    approval: Callable[[dict], Any] | None = None
    destructive: bool = False
    area: str | None = None


@dataclass
class Mcp:
    """MCP for an app (`Kernable.app(mcp=...)`): off by default. `KERNABLE_MCP` overrides
    `enabled`, `transport`, `host` and `port`: `off`, `on`, `stdio`, `http`, `http:<port>` or
    `http:<host>:<port>`, so operations switch it per environment without a code change.

    `transport`: `"stdio"` (the agent starts the app and talks over stdin/stdout) or `"http"`
    (default, at `http://<host>:<port><path>`, default `127.0.0.1:7700/mcp`). `name`: the
    server's name for clients (default the app's service). `instructions`: what the model should
    know about the tools as a whole. `context`: the request context of every call; with stdio,
    the person the agent works for (`sender_identity`). `authenticate(request)`: HTTP, who the
    person is from the request (its `headers`): their `RequestContext`, merged over `context`;
    return `None` or raise to refuse (401). `origins`: browser origins allowed to call; any other
    `Origin` is refused. `approvals`: the domain of the approvals, default `mcp`."""

    enabled: bool = False
    transport: str = "http"
    port: int = 7700
    host: str = "127.0.0.1"
    path: str = "/mcp"
    name: str | None = None
    instructions: str | None = None
    context: "RequestContext | None" = None
    authenticate: Callable[[Any], "RequestContext | None"] | None = None
    origins: list[str] = field(default_factory=list)
    approvals: str = "mcp"
    #: Tools that need allowing (`Tool.area`), allowed by their area: the kit's writes that change
    #: who may do what (`kit.groups`, `kit.invitations`, `kit.memberships`; `kit` for all), or
    #: `kernable` for the event and process tools without a middleware on an open endpoint.
    #: Every other tool is offered as soon as MCP is on.
    allow: list[str] = field(default_factory=list)
    #: A middleware checks every request per person (the kit's, or your own): the event and
    #: process tools are then offered on any endpoint. Detected when one of the app's listeners
    #: checks `*` or `kernable.*` (the kit does); say `True` when it runs in another service.
    checked: bool | None = None


def mcp_settings(options: Mcp | None, env: str | None = None) -> Mcp | None:
    """The app's `Mcp` with `KERNABLE_MCP` applied (`env` defaults to it), or `None` when off.
    Raises `ValueError` for an unknown `KERNABLE_MCP` or a port out of range."""
    o = replace(options) if options is not None else Mcp()
    value = ((os.environ.get("KERNABLE_MCP") if env is None else env) or "").strip()
    if value:
        kind, *rest = value.split(":")
        if kind == "off":
            o.enabled = False
        elif kind == "on":
            o.enabled = True
        elif kind == "stdio" and not rest:
            o.enabled, o.transport = True, "stdio"
        elif kind == "http" and len(rest) <= 2:
            o.enabled, o.transport = True, "http"
            if len(rest) == 2:
                o.host = rest[0]
            if rest:
                o.port = int(rest[-1]) if rest[-1].isdigit() else -1
        else:
            raise ValueError(f"KERNABLE_MCP: off, on, stdio, http, http:<port> or http:<host>:<port>, not {value!r}")
    if not o.enabled:
        return None
    if not 0 <= o.port <= 65535:
        raise ValueError(f"MCP: a port from 0 to 65535, not {o.port}")
    if o.transport not in ("stdio", "http"):
        raise ValueError(f"MCP: transport stdio or http, not {o.transport!r}")
    return o


def tool_of(value: Any) -> Tool | None:
    """A class's `tool` attribute (a `Tool` or a dict of its fields) as a `Tool`."""
    if value is None or isinstance(value, Tool):
        return value
    if isinstance(value, dict):
        return Tool(**value)
    raise ValueError(f"a tool is a Tool or a dict of its fields, not {value!r}")


@dataclass
class McpTool:
    """A tool as offered: its MCP description and what it runs."""

    name: str
    description: str
    input_schema: dict
    annotations: dict
    kind: str  # command, query, approval
    domain: str
    type: str
    once: str
    tool: Tool
    title: str | None = None
    output_schema: dict | None = None
    aggregate_type: str | None = None
    #: A command or query class: its input is converted to the log's camelCase.
    cls: Any = None


def _covers(name: str, area: str) -> bool:
    return area == name or area.startswith(f"{name}.")


def tools_of(domains: list["Domain"], approvals: str = "mcp", allow: list[str] | None = None) -> list[McpTool]:
    """The tools the domains declare, checked: unique names, a known aggregate for each command.
    Raises `ValueError` naming what is wrong."""
    tools: list[McpTool] = []
    for d in domains:
        if d.name == approvals:
            continue
        for type, spec in d.commands.items():
            t = spec.tool_of
            if t is None or (t.area and not any(_covers(a, t.area) for a in allow or [])):
                continue
            aggregate_type = t.aggregate
            if not aggregate_type:
                handling = [a for a in d.aggregates if type in a.handlers]
                if len(handling) != 1:
                    why = "several aggregates handle it" if handling else "no aggregate of the domain handles it"
                    raise ValueError(f"MCP tool {d.name}.{type}: {why}: name one (`aggregate`)")
                aggregate_type = handling[0].name
            once = t.once or "field"
            if once not in ("field", "args", "none"):
                raise ValueError(f"MCP tool {d.name}.{type}: once is field, args or none, not {once!r}")
            tools.append(McpTool(
                **_described(d.name, type, t), input_schema=_input_of(t.input, once),
                annotations={"readOnlyHint": False, "destructiveHint": t.destructive, "idempotentHint": once != "none", "openWorldHint": False},
                kind="command", domain=d.name, type=type, once=once, tool=t, aggregate_type=aggregate_type,
                cls=getattr(spec, "cls", None)))
        for type, spec in d.queries.items():
            t = spec.tool_of
            if t is None or (t.area and not any(_covers(a, t.area) for a in allow or [])):
                continue
            tools.append(McpTool(
                **_described(d.name, type, t), input_schema=_input_of(t.input, "none"), output_schema=t.output,
                annotations={"readOnlyHint": True, "openWorldHint": False},
                kind="query", domain=d.name, type=type, once="none", tool=t, cls=getattr(spec, "cls", None)))
    if any(t.tool.approval for t in tools):
        t = Tool(description="How a call that needed a person's approval stands: pending, declined, or carried out with its result. "
                             "Ask again later while it is pending.",
                 title="Approval status", name=APPROVAL_TOOL,
                 input={"type": "object", "properties": {"approval_id": {"type": "string", "description": "The ID the tool answered with."}},
                        "required": ["approval_id"], "additionalProperties": False})
        tools.append(McpTool(**_described(approvals, "GetApproval", t), input_schema=t.input, annotations={"readOnlyHint": True, "openWorldHint": False},
                             kind="approval", domain=approvals, type="GetApproval", once="none", tool=t))
    seen: set[str] = set()
    for t in tools:
        if not _TOOL_NAME.match(t.name):
            raise ValueError(f"MCP tool name {t.name!r}: letters, digits, _ and -, up to 64 (set `name`)")
        if t.name in seen:
            raise ValueError(f"MCP: two tools are named {t.name} (set `name` on one)")
        seen.add(t.name)
    return tools


def _described(domain: str, type: str, t: Tool) -> dict:
    if not (t.description or "").strip():
        raise ValueError(f"MCP tool {domain}.{type}: a description, for the model")
    return {"name": t.name or f"{domain}_{type}", "title": t.title, "description": t.description}


def _input_of(schema: dict | None, once: str) -> dict:
    """The input schema as offered: an object, with `request_id` for `once="field"`."""
    s = {"type": "object", **(schema or {})}
    if s["type"] != "object":
        raise ValueError("an MCP tool's input is an object schema")
    if once != "field":
        return s
    properties = dict(s.get("properties") or {})
    if _REQUEST_ID in properties:
        raise ValueError(f'an MCP tool with once="field" has no input field {_REQUEST_ID} of its own')
    properties[_REQUEST_ID] = {
        "type": "string", "minLength": 1, "maxLength": 200,
        "description": "A new unique ID for this request. Reuse the same ID only to retry this very request "
                       "(after a timeout, say): it then runs once.",
    }
    return {**s, "properties": properties, "required": [*(s.get("required") or []), _REQUEST_ID]}


def check_schema(value: Any, schema: dict, at: str = "input") -> list[str]:
    """What is wrong with `value` against `schema` (the keywords `Tool.input` lists); empty when
    nothing."""
    errors: list[str] = []
    kind = schema.get("type")
    if kind is not None:
        kinds = kind if isinstance(kind, list) else [kind]
        if not any(_is_type(value, k) for k in kinds):
            return [f"{at}: must be {' or '.join(kinds)}"]
    if "const" in schema and _json(schema["const"]) != _json(value):
        errors.append(f"{at}: must be {_json(schema['const'])}")
    if isinstance(schema.get("enum"), list) and not any(_json(e) == _json(value) for e in schema["enum"]):
        errors.append(f"{at}: must be one of {', '.join(_json(e) for e in schema['enum'])}")
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        if isinstance(schema.get("minimum"), (int, float)) and value < schema["minimum"]:
            errors.append(f"{at}: at least {_num(schema['minimum'])}")
        if isinstance(schema.get("maximum"), (int, float)) and value > schema["maximum"]:
            errors.append(f"{at}: at most {_num(schema['maximum'])}")
    if isinstance(value, str):
        if isinstance(schema.get("minLength"), int) and len(value) < schema["minLength"]:
            errors.append(f"{at}: at least {schema['minLength']} characters")
        if isinstance(schema.get("maxLength"), int) and len(value) > schema["maxLength"]:
            errors.append(f"{at}: at most {schema['maxLength']} characters")
        if isinstance(schema.get("pattern"), str) and not re.search(schema["pattern"], value):
            errors.append(f"{at}: must match {schema['pattern']}")
    if isinstance(value, list):
        if isinstance(schema.get("minItems"), int) and len(value) < schema["minItems"]:
            errors.append(f"{at}: at least {schema['minItems']} items")
        if isinstance(schema.get("maxItems"), int) and len(value) > schema["maxItems"]:
            errors.append(f"{at}: at most {schema['maxItems']} items")
        if isinstance(schema.get("items"), dict):
            for i, v in enumerate(value):
                errors.extend(check_schema(v, schema["items"], f"{at}[{i}]"))
    if isinstance(value, dict):
        properties = schema.get("properties") or {}
        for name in schema.get("required") or []:
            if value.get(name) is None:
                errors.append(f"{at}.{name}: required")
        extra = schema.get("additionalProperties")
        for name, v in value.items():
            if name in properties:
                errors.extend(check_schema(v, properties[name], f"{at}.{name}"))
            elif extra is False:
                errors.append(f"{at}.{name}: not expected")
            elif isinstance(extra, dict):
                errors.extend(check_schema(v, extra, f"{at}.{name}"))
    return errors


def _is_type(value: Any, kind: str) -> bool:
    if kind == "object":
        return isinstance(value, dict)
    if kind == "array":
        return isinstance(value, list)
    if kind == "string":
        return isinstance(value, str)
    if kind == "integer":
        return (isinstance(value, int) and not isinstance(value, bool)) or (isinstance(value, float) and value.is_integer())
    if kind == "number":
        return isinstance(value, (int, float)) and not isinstance(value, bool) and value == value and abs(value) != float("inf")
    if kind == "boolean":
        return isinstance(value, bool)
    if kind == "null":
        return value is None
    return True


def _json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"))


def _num(n: float) -> str:
    return str(int(n)) if isinstance(n, float) and n.is_integer() else str(n)


def _canonical(value: Any) -> str:
    """JSON with its object keys sorted, so equal arguments hash alike (as the other SDKs do)."""
    if isinstance(value, list):
        return "[" + ",".join(_canonical(v) for v in value) + "]"
    if isinstance(value, dict):
        return "{" + ",".join(f"{_json(k)}:{_canonical(value[k])}" for k in sorted(value)) + "}"
    if isinstance(value, float) and value.is_integer():
        return str(int(value))
    return _json(value)


def _digest(*parts: str) -> str:
    h = hashlib.sha256()
    for p in parts:
        h.update(p.encode())
        h.update(b"\0")
    return h.hexdigest()[:32]


def command_id_of(tool: McpTool, args: dict, now: datetime | None = None) -> str:
    """The command ID of a tool call: the same for a retried call (`once`), else new. The same
    in every SDK, so an app may move between languages."""
    if tool.once == "field":
        return f"mcp-{_digest(tool.name, str(args.get(_REQUEST_ID)))}"
    if tool.once == "args":
        data = {k: v for k, v in args.items() if k != _REQUEST_ID}
        day = (now or datetime.now(timezone.utc)).astimezone(timezone.utc).strftime("%Y-%m-%d")
        return f"mcp-{_digest(tool.name, _canonical(data), day)}"
    return str(uuid.uuid4())


def _answer(structured: dict, text: str | None = None) -> dict:
    return {"content": [{"type": "text", "text": text if text is not None else _json(structured)}], "structuredContent": structured}


def _refusal(code: str, message: str) -> dict:
    return {"content": [{"type": "text", "text": f"{code}: {message}"}], "structuredContent": {"code": code, "message": message}, "isError": True}


def _outcome(outcome: "Outcome") -> dict:
    if not outcome.committed:
        return _refusal(outcome.code, outcome.message)
    events = [{"type": e.type, "aggregateType": e.aggregate_type, "aggregateId": e.aggregate_id, "data": e.data,
               **({"redacted": list(e.redacted)} if e.redacted else {})} for e in outcome.events]
    return _answer({"committed": True, "events": events, "position": outcome.events[-1].position if outcome.events else None})


@dataclass
class Caller:
    """Who calls: the client (from `initialize`) and the person's request context."""

    context: "RequestContext"
    client: str | None = None


class McpServer:
    """The protocol: answers JSON-RPC messages with the app's tools. One per app (`App.mcp`);
    the transports call `handle`."""

    def __init__(self, k: "Kernable", settings: Mcp, tools: list[McpTool], name: str, version: str):
        self.tools = tools
        self._by_name = {t.name: t for t in tools}
        self._k = k
        self._settings = settings
        self._name = name
        self._version = version
        self._http: ThreadingHTTPServer | None = None
        self._sessions: dict[str, str | None] = {}
        self._lock = threading.Lock()
        #: Called when stdin ends (the agent is gone): the app stops.
        self.on_closed: Callable[[], None] | None = None

    @property
    def where(self) -> str:
        """Where it serves, for the app's overview."""
        s = self._settings
        if s.transport == "stdio":
            return "stdio"
        port = self._http.server_address[1] if self._http else s.port
        host = f"[{s.host}]" if ":" in s.host else s.host
        return f"http://{host}:{port}{s.path}"

    def start(self) -> None:
        """Starts the transport in a thread of its own. HTTP: listening once it returns (raises
        `OSError` if the port is taken)."""
        from . import RequestContext

        if self._settings.transport == "stdio":
            caller = Caller(context=self._settings.context or RequestContext())

            def read() -> None:
                for line in sys.stdin:
                    if line.strip():
                        threading.Thread(target=self._stdio, args=(line, caller), daemon=True).start()
                if self.on_closed:
                    self.on_closed()

            threading.Thread(target=read, name="kernable mcp", daemon=True).start()
            return
        server = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *args) -> None:  # the SDK logs to stderr itself, not per request
                pass

            def do_GET(self) -> None:
                server._http_other(self)

            def do_DELETE(self) -> None:
                server._http_other(self)

            def do_PUT(self) -> None:
                server._http_other(self)

            def do_POST(self) -> None:
                server._http_post(self)

        self._http = ThreadingHTTPServer((self._settings.host, self._settings.port), Handler)
        self._http.daemon_threads = True
        threading.Thread(target=self._http.serve_forever, name="kernable mcp", daemon=True).start()

    def stop(self) -> None:
        """Stops the HTTP server (stdio ends with the process)."""
        if self._http is not None:
            self._http.shutdown()
            self._http.server_close()
            self._http = None

    def _stdio(self, line: str, caller: Caller) -> None:
        reply = self._receive(line, caller)
        if reply is not None:
            with self._lock:
                sys.stdout.write(_json(reply) + "\n")
                sys.stdout.flush()

    def _receive(self, text: str, caller: Caller) -> dict | None:
        try:
            message = json.loads(text)
        except ValueError:
            return {"jsonrpc": "2.0", "id": None, "error": {"code": -32700, "message": "not JSON"}}
        if not isinstance(message, dict):
            return {"jsonrpc": "2.0", "id": None, "error": {"code": -32600, "message": "one JSON-RPC message per request (no batches)"}}
        return self.handle(message, caller)

    def handle(self, message: dict, caller: Caller) -> dict | None:
        """Answers one JSON-RPC message; `None` for a notification or a response."""
        if "method" not in message or message.get("id") is None:
            return None
        id = message["id"]
        params = message.get("params") or {}
        method = message["method"]

        def reply(result: Any) -> dict:
            return {"jsonrpc": "2.0", "id": id, "result": result}

        def fail(code: int, text: str) -> dict:
            return {"jsonrpc": "2.0", "id": id, "error": {"code": code, "message": text}}

        if method == "initialize":
            asked = params.get("protocolVersion") if isinstance(params.get("protocolVersion"), str) else ""
            info = params.get("clientInfo") or {}
            if info.get("name"):
                caller.client = f"{info['name']} {info['version']}" if info.get("version") else info["name"]
            result = {
                "protocolVersion": asked if asked in MCP_VERSIONS else MCP_VERSIONS[0],
                "capabilities": {"tools": {"listChanged": False}},
                "serverInfo": {"name": self._name, "version": self._version},
            }
            if self._settings.instructions:
                result["instructions"] = self._settings.instructions
            return reply(result)
        if method == "ping":
            return reply({})
        if method == "tools/list":
            return reply({"tools": [self._listed(t) for t in self.tools]})
        if method == "tools/call":
            tool = self._by_name.get(params.get("name")) if isinstance(params.get("name"), str) else None
            if tool is None:
                return fail(-32602, f"no tool {_json(params.get('name'))}")
            args = params.get("arguments")
            if args is None:
                args = {}
            if not isinstance(args, dict):
                return reply(_refusal("invalid_input", "the arguments are an object"))
            return reply(self.call(tool, args, caller))
        return fail(-32601, f"no method {method}")

    @staticmethod
    def _listed(t: McpTool) -> dict:
        out: dict = {"name": t.name}
        if t.title:
            out["title"] = t.title
        out["description"] = t.description
        out["inputSchema"] = t.input_schema
        if t.output_schema:
            out["outputSchema"] = t.output_schema
        out["annotations"] = t.annotations
        return out

    def call(self, tool: McpTool, args: dict, caller: Caller) -> dict:
        """Runs a tool: checks the input, then submits the command (or holds it for approval) or
        asks the query."""
        from . import NotSettled, Rejected, RequestContext
        from .messages import to_wire

        errors = check_schema(args, tool.input_schema)
        if errors:
            return _refusal("invalid_input", "; ".join(errors))
        base = self._settings.context or RequestContext()
        who = caller.context
        attributes = {**base.attributes, **who.attributes, "mcp.tool": tool.name}
        if caller.client:
            attributes["mcp.client"] = caller.client
        context = replace(base, **{k: v for k, v in vars(who).items() if v not in ("", None, False, {}) and k != "attributes"},
                          attributes=attributes)
        # The call runs in the person's tenant, if their context names one; else in the client's.
        tenant = context.sender_tenant or None
        try:
            if tool.kind == "approval":
                row = self._k.query(self._settings.approvals, "GetApproval", {"id": str(args.get("approval_id"))}, context=context, tenant=tenant)
                return _answer(row) if row else _refusal("not_found", f"no approval {args.get('approval_id')}")
            data = {k: v for k, v in args.items() if k != _REQUEST_ID}
            wire = to_wire(data) if tool.cls is not None else data
            if tool.kind == "query":
                answer = self._k.query(tool.domain, tool.type, wire, context=context, tenant=tenant)
                return _answer(answer if isinstance(answer, dict) else {"result": answer})
            command_id = command_id_of(tool, args)
            which = tool.tool.aggregate_id
            if callable(which):
                aggregate_id = which(data)
            elif isinstance(which, str):
                aggregate_id = data.get(which)
            elif isinstance(data.get("id"), str) and data["id"]:
                aggregate_id = data["id"]
            else:
                aggregate_id = f"{tool.aggregate_type}-{command_id.removeprefix('mcp-')[:16]}"
            if not isinstance(aggregate_id, str) or not aggregate_id:
                return _refusal("invalid_input", "the input names no aggregate (its ID)")
            held = tool.tool.approval(data) if tool.tool.approval else None
            if held:
                reason = "needs a person's approval" if held is True else str(held)
                return self._hold(tool, {"domain": tool.domain, "aggregateType": tool.aggregate_type, "aggregateId": aggregate_id,
                                         "type": tool.type, "data": wire, "id": command_id}, reason, context, tenant)
            return _outcome(self._k.submit(tool.domain, tool.aggregate_type, aggregate_id, tool.type, wire, id=command_id, context=context,
                                           tenant=tenant))
        except NotSettled as err:
            return _outcome(err.outcome)
        except Rejected as err:
            return _refusal(err.code, str(err))
        except Exception as err:  # the kernel away, a grant missing: the model hears it
            details = getattr(err, "details", None)
            return _refusal("unavailable", details() if callable(details) else str(err))

    def _hold(self, tool: McpTool, command: dict, reason: str, context: "RequestContext", tenant: str | None) -> dict:
        approvals = self._settings.approvals
        id = f"a-{command['id'].removeprefix('mcp-')[:24]}"
        outcome = self._k.submit(approvals, "approval", id, "Request", {"tool": tool.name, "reason": reason, "command": command},
                                 id=f"{command['id']}-approval", context=context, tenant=tenant)
        if not outcome.committed and outcome.code != "approval_exists":
            return _refusal(outcome.code, outcome.message)
        return _answer({"approval_id": id, "state": "pending", "reason": reason},
                       f"Not carried out yet: {reason}. A person has to approve it. Approval ID: {id}. "
                       f"Ask {APPROVAL_TOOL} with this ID how it stands; do not call the tool again for it.")

    def _http_other(self, h: BaseHTTPRequestHandler) -> None:
        if h.path.split("?")[0] != self._settings.path:
            return self._send(h, 404, {"error": "not found"})
        if not self._origin_ok(h):
            return self._send(h, 403, {"error": "origin not allowed"})
        if h.command == "DELETE":
            session = h.headers.get("mcp-session-id")
            if session:
                self._sessions.pop(session, None)
            return self._send(h, 200)
        self._send(h, 405, headers={"allow": "POST, DELETE"})

    def _origin_ok(self, h: BaseHTTPRequestHandler) -> bool:
        origin = h.headers.get("origin")
        return not origin or origin in self._settings.origins

    def _http_post(self, h: BaseHTTPRequestHandler) -> None:
        from . import RequestContext

        s = self._settings
        if h.path.split("?")[0] != s.path:
            return self._send(h, 404, {"error": "not found"})
        if not self._origin_ok(h):
            return self._send(h, 403, {"error": "origin not allowed"})
        version = h.headers.get("mcp-protocol-version")
        if version and version not in MCP_VERSIONS:
            return self._send(h, 400, {"error": f"protocol version {version} is not supported"})
        length = int(h.headers.get("content-length") or 0)
        if length > 4 * 1024 * 1024:
            return self._send(h, 413, {"error": "the request is too large"})
        body = h.rfile.read(length) if length else b""
        context = RequestContext()
        if s.authenticate is not None:
            try:
                who = s.authenticate(h)
            except Exception as err:
                return self._send(h, 401, {"error": str(err) or "not authenticated"})
            if who is None:
                return self._send(h, 401, {"error": "not authenticated"})
            context = who
        session = h.headers.get("mcp-session-id")
        caller = Caller(context=context, client=self._sessions.get(session) if session else None)
        try:
            message = json.loads(body.decode("utf-8") or "null")
        except ValueError:
            return self._send(h, 400, {"jsonrpc": "2.0", "id": None, "error": {"code": -32700, "message": "not JSON"}})
        if not isinstance(message, dict):
            return self._send(h, 400, {"jsonrpc": "2.0", "id": None, "error": {"code": -32600, "message": "one JSON-RPC message per request (no batches)"}})
        reply = self.handle(message, caller)
        headers = {}
        if message.get("method") == "initialize" and reply and "result" in reply:
            session = str(uuid.uuid4())
            with self._lock:
                self._sessions[session] = caller.client
                # Sessions only name the client for the record; a few thousand at most are remembered.
                while len(self._sessions) > 4096:
                    self._sessions.pop(next(iter(self._sessions)))
            headers["mcp-session-id"] = session
        if reply is None:
            return self._send(h, 202, headers=headers)
        self._send(h, 200, reply, headers)

    @staticmethod
    def _send(h: BaseHTTPRequestHandler, status: int, body: Any = None, headers: dict | None = None) -> None:
        data = b"" if body is None else _json(body).encode()
        h.send_response(status)
        if body is not None:
            h.send_header("content-type", "application/json")
        for k, v in (headers or {}).items():
            h.send_header(k, v)
        h.send_header("content-length", str(len(data)))
        h.end_headers()
        h.wfile.write(data)


# --- Approvals ----------------------------------------------------------------------------------

def approvals_domain(name: str = "mcp") -> "Domain":
    """The approvals of an app's MCP tools (`Tool.approval`), as a domain of their own (default
    `mcp`): the aggregate `approval` (`Request`, `Approve`, `Decline`, `Finish`), the read model
    `<name>-approvals` (`GetApproval {"id"}`, `ListApprovals {"state"?}`) and the reactor
    `<name>-runner`, which carries out an approved command (with its own command ID, so once) as
    the person who asked for it (their tenant, identity, account and session, as their request
    named them: a middleware decides it as theirs, and refuses it if their session ended
    meanwhile), and records how it went (the approver in `attributes["<name>.approved_by"]`). The
    view keeps each tenant's approvals apart. `Kernable.app` adds it when a tool asks for
    approval. The held command's data is kept in the vault and erased once it is carried out or
    declined: the command itself then holds it. Your middleware decides who may approve (`<name>.Approve`), and the approver
    also needs `<name>.Finish`: the runner records how it went in their name."""
    from . import Rejected, domain

    d = domain(name)

    def subject(_data, id):
        return f"{name}-approval:{id}"

    d.event("ApprovalRequested", 1).personal(["command"], subject)
    d.event("ApprovalGranted", 1).personal(["command"], subject)
    d.event("ApprovalClosed", 1).erases(subject)
    approval = d.aggregate("approval", {"state": "none"})
    approval.apply("ApprovalRequested", lambda s, data: {"state": "pending", "command": data["command"], "as": data.get("as"),
                                                         "tool": data.get("tool")})
    approval.apply("ApprovalGranted", lambda s, data: {**s, "state": "granted"})
    approval.apply("ApprovalDeclined", lambda s, data: {**s, "state": "declined"})
    approval.apply("ApprovalCarriedOut", lambda s, data: {**s, "state": "done"})
    approval.apply("ApprovalClosed", lambda s, data: {"state": s["state"], "as": s.get("as"), "tool": s.get("tool")})

    def undecided(s) -> None:
        if s["state"] == "none":
            raise Rejected("no such approval", "not_found")
        if s["state"] != "pending":
            raise Rejected("this approval is decided already", "decided")

    def request(s, data, cmd, ctx):
        if s["state"] != "none":
            raise Rejected("this approval exists already", "approval_exists")
        r = ctx.request
        # Who asked, as their request named them: the approved command runs so.
        as_ = {"tenant": r.sender_tenant or None, "identity": r.sender_identity or None,
               "account": r.sender_account or None, "session": r.sender_session or None}
        if r.bypass_authorization:
            as_["bypass"] = True
        return [{"type": "ApprovalRequested", "data": {"tool": data["tool"], "reason": data["reason"], "command": data["command"],
                                                       "by": r.sender_identity or None, "as": as_}}]

    def approve_(s, data, cmd, ctx):
        undecided(s)
        return [{"type": "ApprovalGranted", "data": {"by": ctx.request.sender_identity or None, "note": (data or {}).get("note"),
                                                     "command": s["command"], "requested_as": s.get("as"), "tool": s.get("tool")}}]

    def decline_(s, data, cmd, ctx):
        undecided(s)
        return [{"type": "ApprovalDeclined", "data": {"by": ctx.request.sender_identity or None, "note": (data or {}).get("note")}},
                {"type": "ApprovalClosed", "data": {}}]

    def finish(s, data):
        if s["state"] != "granted":
            raise Rejected("this approval is not granted", "not_granted")
        return [{"type": "ApprovalCarriedOut", "data": data}, {"type": "ApprovalClosed", "data": {}}]

    approval.command("Request", request)
    approval.command("Approve", approve_)
    approval.command("Decline", decline_)
    approval.command("Finish", finish)

    # Per tenant: `(tenant, id)`.
    rows: dict[tuple[str, str], dict] = {}
    view = d.read_model(f"{name}-approvals")

    @view.on("ApprovalRequested")
    def _(data, evt):
        rows[(evt.tenant, evt.aggregate_id)] = {
            "id": evt.aggregate_id, "state": "pending", "tool": data["tool"], "reason": data["reason"], "requested_by": data.get("by"),
            "requested_at": evt.created_at.astimezone(timezone.utc).isoformat().replace("+00:00", "Z"),
            "decided_by": None, "note": None, "result": None,
        }

    def decide(state):
        def on(data, evt):
            row = rows.get((evt.tenant, evt.aggregate_id))
            if row:
                row.update(state=state, decided_by=data.get("by"), note=data.get("note"))
        return on

    view.on("ApprovalGranted", decide("approved"))
    view.on("ApprovalDeclined", decide("declined"))

    @view.on("ApprovalCarriedOut")
    def _(data, evt):
        row = rows.get((evt.tenant, evt.aggregate_id))
        if row:
            row.update(state="carried_out" if data.get("committed") else "failed", result=data)

    view.query("GetApproval", lambda data, qry: rows.get((qry.tenant, (data or {}).get("id"))))
    view.query("ListApprovals", lambda data, qry: [r for (tenant, _), r in rows.items()
                                                   if tenant == qry.tenant and (not (data or {}).get("state") or r["state"] == data["state"])])

    runner = d.reactor(f"{name}-runner")

    @runner.on("ApprovalGranted")
    def _(data, evt, ctx):
        held = data.get("command")
        if not held:
            return  # erased before it ran: nothing left to do
        # As the person who asked for it (the agent worked for them); the approver is on record.
        follow = ctx.follow()
        attributes = {**follow.attributes, f"{name}.approval": evt.aggregate_id}
        if data.get("by"):
            attributes[f"{name}.approved_by"] = data["by"]
        if data.get("tool"):
            attributes["mcp.tool"] = data["tool"]
        context = replace(follow, attributes=attributes)
        as_ = data.get("requested_as")
        if as_:
            context = replace(context, sender_tenant=as_.get("tenant") or "", sender_identity=as_.get("identity") or "",
                              sender_account=as_.get("account") or "", sender_session=as_.get("session") or "",
                              on_behalf_of="", bypass_authorization=bool(as_.get("bypass")))
        try:
            events = ctx.submit(held["aggregateType"], held["aggregateId"], held["type"], held.get("data"), id=held["id"],
                                domain=held["domain"], context=context)
            result: dict = {"committed": True}
            if events:
                result["position"] = events[-1].position
        except Rejected as err:
            result = {"committed": False, "code": err.code, "message": str(err)}
        ctx.submit("approval", evt.aggregate_id, "Finish", result, id=f"{held['id']}-finished", domain=name)

    return d


def approve(k: "Kernable", id: str, *, note: str | None = None, context: "RequestContext | None" = None, domain: str = "mcp",
            tenant: str | None = None) -> "Outcome":
    """A person approves a held tool call (`Tool.approval`): the command then runs. `context`
    names the person (`sender_identity`); your middleware decides who may. Returns the outcome of
    recording the approval (rejected `decided` if it was decided already)."""
    return k.submit(domain, "approval", id, "Approve", {"note": note}, context=context, tenant=tenant)


def decline(k: "Kernable", id: str, *, note: str | None = None, context: "RequestContext | None" = None, domain: str = "mcp",
            tenant: str | None = None) -> "Outcome":
    """A person declines a held tool call: it never runs. See `approve`."""
    return k.submit(domain, "approval", id, "Decline", {"note": note}, context=context, tenant=tenant)


# --- The kernel's events and process cases ------------------------------------------------------

_MAX_ROWS = 200


def _limit(n: Any) -> int:
    return min(n, _MAX_ROWS) if isinstance(n, int) and not isinstance(n, bool) and n > 0 else 50


def _time_of(t: Any) -> float | None:
    if isinstance(t, (int, float)) and not isinstance(t, bool):
        return float(t)
    if isinstance(t, str) and t:
        return datetime.fromisoformat(t.replace("Z", "+00:00")).timestamp() * 1000
    return None


def _iso(d: datetime) -> str:
    return d.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def events_domain(area: str | None = None) -> "Domain":
    """The `kernable` read model: every event the app's key may read, in memory, with the vault's
    values left out (`None`, named in `redacted`), answering `GetEvents` (one aggregate's
    history), `FindEvents` (the tenant's events by type and time), `GetCase` and `ListCases`
    (process cases, from their events). Each query is a query like any other: the kernel puts it
    through the middleware, which decides per person (the kit: tenant, identity, permission;
    `GetEvents` carries the aggregate as its target, so relations apply). Its tools come with MCP;
    without a middleware they are offered only over stdio or on a loopback address unless allowed
    (`allow=["kernable"]`). It rebuilds from the first event on every start."""
    from . import Rejected, domain

    d = domain("kernable")
    events: dict[int, dict] = {}
    by_aggregate: dict[str, list[int]] = {}
    by_tenant: dict[str, list[int]] = {}
    cases: dict[str, list[str]] = {}
    view = d.read_model("kernable-events")

    def strip(row: dict) -> dict:
        return {k: v for k, v in row.items() if k not in ("tenant", "domain")}

    @view.on("*", raw=True, vault=False)
    def _(data, evt, ctx):
        aggregate_type = f"{evt.domain}.{evt.aggregate_type}"
        row = {"position": evt.position, "type": f"{evt.domain}.{evt.type}", "aggregateType": aggregate_type,
               "aggregateId": evt.aggregate_id, "data": data}
        if evt.redacted:
            row["redacted"] = list(evt.redacted)
        row.update(at=_iso(evt.created_at), by=ctx.request.sender_identity or None, tenant=evt.tenant, domain=evt.domain)
        events[evt.position] = row
        by_aggregate.setdefault(f"{evt.tenant}|{aggregate_type}|{evt.aggregate_id}", []).append(evt.position)
        by_tenant.setdefault(evt.tenant, []).append(evt.position)
        if evt.domain == "process":
            ids = cases.setdefault(f"{evt.tenant}|{evt.aggregate_type}", [])
            if evt.aggregate_id not in ids:
                ids.append(evt.aggregate_id)

    @view.query("GetEvents")
    def _(q, qry):
        after = q.get("after") or 0
        positions = [p for p in by_aggregate.get(f"{qry.tenant}|{q.get('aggregateType')}|{q.get('aggregateId')}", []) if p > after]
        page = [strip(events[p]) for p in positions[:_limit(q.get("limit"))]]
        return {"events": page, **({"next": page[-1]["position"]} if len(positions) > len(page) else {})}

    @view.query("FindEvents")
    def _(q, qry):
        since, until, limit, before = _time_of(q.get("since")), _time_of(q.get("until")), _limit(q.get("limit")), q.get("before")
        kind, aggregate_type = q.get("type"), q.get("aggregateType")
        found, next_ = [], None
        for p in reversed(by_tenant.get(qry.tenant, [])):
            row = events[p]
            if before is not None and p >= before:
                continue
            if kind and not (kind == row["type"] or (kind.endswith(".*") and row["type"].startswith(kind[:-1]))):
                continue
            if aggregate_type and aggregate_type != row["aggregateType"]:
                continue
            at = _time_of(row["at"])
            if (since is not None and at < since) or (until is not None and at > until):
                continue
            if len(found) == limit:
                next_ = found[-1]["position"]
                break
            found.append(strip(row))
        return {"events": found, **({"next": next_} if next_ is not None else {})}

    def case_of(tenant: str, process: str, case_id: str) -> dict | None:
        positions = by_aggregate.get(f"{tenant}|process.{process}|{case_id}")
        if not positions:
            return None
        c = {"process": process, "caseId": case_id, "key": "", "state": "running", "step": None, "waitingUntil": None,
             "incident": None, "end": None, "startedAt": events[positions[0]]["at"], "endedAt": None, "steps": []}
        for p in positions:
            e = events[p]
            data = e["data"] if isinstance(e["data"], dict) else {}
            t = e["type"]
            if t == "process.ProcessStarted":
                c["key"] = str(data.get("key") or "")
            elif t == "process.StepReached":
                c.update(step=data.get("step"), waitingUntil=None)
            elif t == "process.TimerSet":
                at = data.get("at")
                c["waitingUntil"] = _iso(datetime.fromtimestamp(at / 1000, timezone.utc)) if isinstance(at, (int, float)) else None
            elif t == "process.StepCompleted":
                c["steps"].append({"step": str(data.get("step")), "outcome": str(data.get("outcome") or ""), "next": data.get("next"), "at": e["at"]})
            elif t == "process.IncidentRaised":
                c.update(state="incident", incident={"code": str(data.get("code") or ""), "message": str(data.get("message") or "")})
            elif t == "process.IncidentResolved":
                c.update(state="running", incident=None)
            elif t == "process.CaseCancelled":
                c.update(state="cancelled", end=data.get("end"))
            elif t == "process.ProcessEnded":
                c.update(state="cancelled" if c["state"] == "cancelled" else "ended", end=data.get("end") or c["end"],
                         endedAt=e["at"], step=None, waitingUntil=None)
        return c

    @view.query("GetCase")
    def _(q, qry):
        c = case_of(qry.tenant, q.get("process", ""), q.get("caseId", ""))
        if c is None:
            raise Rejected(f"No case {q.get('caseId')} of {q.get('process')}", "not_found")
        return c

    @view.query("ListCases")
    def _(q, qry):
        found = []
        for case_id in reversed(cases.get(f"{qry.tenant}|{q.get('process')}", [])):
            c = case_of(qry.tenant, q["process"], case_id)
            if (q.get("key") and c["key"] != q["key"]) or (q.get("state") and c["state"] != q["state"]):
                continue
            found.append({**c, "steps": []})
            if len(found) == _limit(q.get("limit")):
                break
        return {"cases": found}

    qualified = {"type": "string", "description": "Qualified: domain.type, e.g. shop.order"}
    limit = {"type": "integer", "minimum": 1, "maximum": _MAX_ROWS, "description": f"At most this many (default 50, at most {_MAX_ROWS})"}
    process = {"type": "string", "description": "The process, qualified: shop.fulfilment"}
    d.query("GetEvents").tool(
        "The history of one aggregate (an order, a customer, ...): its events in order, when, and who sent the command behind each. "
        "Personal data is left out. Page on with after: next.",
        area=area,
        input={"type": "object", "properties": {"aggregateType": qualified, "aggregateId": {"type": "string"},
                                                "after": {"type": "integer", "minimum": 0}, "limit": limit},
               "required": ["aggregateType", "aggregateId"], "additionalProperties": False})
    d.query("GetEvents").target_of = ("", "aggregateId", "aggregateType")
    d.query("FindEvents").tool(
        "Searches the tenant's events, newest first: by type (shop.OrderPlaced, or shop.* for a domain), by aggregate type, "
        "by time (ISO dates). Personal data is left out. Page on with before: next.",
        area=area,
        input={"type": "object", "properties": {"type": {"type": "string"}, "aggregateType": qualified, "since": {"type": "string"},
                                                "until": {"type": "string"}, "before": {"type": "integer", "minimum": 0}, "limit": limit},
               "additionalProperties": False})
    d.query("GetCase").tool(
        "Where one business process case stands: its step, what it waits for (until when), an incident, the steps so far, and how it ended.",
        area=area,
        input={"type": "object", "properties": {"process": process, "caseId": {"type": "string", "description": "The case's ID: o1#1"}},
               "required": ["process", "caseId"], "additionalProperties": False})
    d.query("ListCases").tool(
        "A business process's cases, newest first: by key (what a case is about, e.g. an order's ID) or state "
        "(running, incident, ended, cancelled).",
        area=area,
        input={"type": "object", "properties": {"process": process, "key": {"type": "string"},
                                                "state": {"enum": ["running", "incident", "ended", "cancelled"]}, "limit": limit},
               "required": ["process"], "additionalProperties": False})
    return d

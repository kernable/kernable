package kernable

// MCP (Model Context Protocol): an app's commands and queries as tools for AI agents. The
// protocol is implemented here (JSON-RPC 2.0 over stdio or Streamable HTTP), without an MCP
// library: initialize, ping, tools/list and tools/call. Switched on per app (AppOptions.MCP,
// KERNABLE_MCP); only commands and queries declared with a tool are offered.

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"net"
	"net/http"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"
)

// MCPVersions are the MCP protocol versions this server speaks, newest first.
var MCPVersions = []string{"2025-11-25", "2025-06-18", "2025-03-26"}

// ApprovalTool is the tool the model asks how an approval stands.
const ApprovalTool = "mcp_approval"

const mcpRequestID = "request_id"

var toolName = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)

// Once is how an MCP tool keeps a command from running twice when an AI model calls it again
// (after a timeout, say).
type Once string

const (
	// OnceField: the tool's input gets a request_id the model is told to reuse when it retries
	// the same request; the same request_id is the same command (the default for commands).
	OnceField Once = "field"
	// OnceArgs: the same arguments on the same day (UTC) are the same command.
	OnceArgs Once = "args"
	// OnceNone: every call is a new command (queries are always OnceNone).
	OnceNone Once = "none"
)

// ToolOptions offer a command or query to AI agents as an MCP tool (see AppOptions.MCP),
// declared on the domain: d.Command("Place").Tool(kernable.ToolOptions{...}). Only what is
// declared is offered.
type ToolOptions struct {
	// What the tool does, for the model: when to use it, what it changes. Required.
	Description string
	// A short name for people (clients show it).
	Title string
	// The tool's name; default <domain>_<type> (shop_Place). Letters, digits, _ and -, up to 64.
	Name string
	// The input as a JSON Schema of an object (default: no input). The SDK checks a call
	// against it before anything is sent: type, properties, required, additionalProperties,
	// enum, const, minimum, maximum, minLength, maxLength, pattern, items, minItems, maxItems;
	// other keywords are passed on to the model but not checked.
	Input map[string]any
	// Queries: the answer as a JSON Schema of an object, for the model.
	Output map[string]any
	// Commands: how a retried call stays one command; default OnceField.
	Once Once
	// Commands: the aggregate type, if more than one of the domain's aggregates handles it.
	Aggregate string
	// Commands: the input field that holds the aggregate's ID. Default: the input's id, if it has
	// one; else a new aggregate whose ID comes from the command's ID, so a retried call reaches
	// the same one.
	AggregateIDField string
	// Commands: the aggregate's ID from the input, instead of AggregateIDField.
	AggregateID func(input map[string]any) string
	// Commands: when a person must approve the call first: return a reason to hold it, "" to
	// run it at once. The tool answers "needs approval" with an ID, the model can ask
	// mcp_approval how it stands, and the command runs once a person approves it (Approve). It
	// decides before the command runs: hold only what a person may allow.
	Approval func(input map[string]any) string
	// Commands: the tool may destroy or overwrite something (a hint for clients).
	Destructive bool
	// The tool needs allowing: offered only when the app allows its area (MCPOptions.Allow). For
	// tools that change who may do what (the kit's kit.groups, kit.invitations, kit.memberships)
	// or that no middleware would check. Without an area a tool is offered as soon as MCP is on.
	Area string
}

// Tool offers the command to AI agents as an MCP tool, described for the model; served when the
// app's MCP is on (AppOptions.MCP).
func (s *CommandSchema) Tool(o ToolOptions) *CommandSchema {
	s.tool = &o
	return s
}

// Tool offers the query to AI agents as a read-only MCP tool, described for the model (Output
// describes the answer).
func (s *QuerySchema) Tool(o ToolOptions) *QuerySchema {
	s.tool = &o
	return s
}

// MCPOptions switch MCP on for an app (AppOptions.MCP): off by default. KERNABLE_MCP overrides
// Enabled, Transport, Host and Port: off, on, stdio, http, http:<port> or http:<host>:<port>,
// so operations switch it per environment without a code change.
//
// Every call is a normal command or query, signed with the app's key; the agent's client is
// recorded in its context's Attributes (mcp.client, mcp.tool), the person in SenderIdentity, so
// middleware decides as for any request.
type MCPOptions struct {
	// Serve the app's tools.
	Enabled bool
	// "stdio" (the agent starts the app and talks over stdin/stdout) or "http" (default).
	Transport string
	// HTTP: the port (default 7700).
	Port int
	// HTTP: the address to listen on (default 127.0.0.1).
	Host string
	// HTTP: the endpoint's path (default /mcp).
	Path string
	// The server's name for clients (default: the app's service).
	Name string
	// What the model should know about the tools as a whole.
	Instructions string
	// The request context of every call: with stdio, the person the agent works for.
	Context *RequestContext
	// HTTP: who the person is, from the request (its Authorization header, say): their request
	// context, merged over Context. Return nil or an error to refuse the request (401).
	Authenticate func(r *http.Request) (*RequestContext, error)
	// HTTP: browser origins allowed to call; a request with any other Origin is refused.
	Origins []string
	// The domain of the approvals (ToolOptions.Approval), default mcp.
	Approvals string
	// Tools that need allowing (ToolOptions.Area), allowed by their area: the kit's writes that
	// change who may do what (kit.groups, kit.invitations, kit.memberships; kit for all), or
	// kernable for the event and process tools without a middleware on an open endpoint. Every
	// other tool is offered as soon as MCP is on.
	Allow []string
	// A middleware checks every request per person (the kit's, or your own): the event and
	// process tools are then offered on any endpoint. Detected when one of the app's listeners
	// checks * or kernable.* (the kit does); set it when the middleware runs in another service.
	Checked *bool
}

// MCPSettings applies env (KERNABLE_MCP) over the app's options and the defaults: the settings,
// or nil when MCP is off.
func MCPSettings(o *MCPOptions, env string) (*MCPOptions, error) {
	s := MCPOptions{}
	if o != nil {
		s = *o
	}
	if s.Transport == "" {
		s.Transport = "http"
	}
	if s.Host == "" {
		s.Host = "127.0.0.1"
	}
	if s.Port == 0 {
		s.Port = 7700
	}
	if s.Path == "" {
		s.Path = "/mcp"
	}
	if s.Approvals == "" {
		s.Approvals = "mcp"
	}
	if v := strings.TrimSpace(env); v != "" {
		parts := strings.Split(v, ":")
		kind, rest := parts[0], parts[1:]
		switch {
		case kind == "off":
			s.Enabled = false
		case kind == "on":
			s.Enabled = true
		case kind == "stdio" && len(rest) == 0:
			s.Enabled, s.Transport = true, "stdio"
		case kind == "http" && len(rest) <= 2:
			s.Enabled, s.Transport = true, "http"
			if len(rest) == 2 {
				s.Host = rest[0]
			}
			if len(rest) > 0 {
				p, err := strconv.Atoi(rest[len(rest)-1])
				if err != nil {
					p = -1
				}
				s.Port = p
			}
		default:
			return nil, fmt.Errorf("KERNABLE_MCP: off, on, stdio, http, http:<port> or http:<host>:<port>, not %q", v)
		}
	}
	if !s.Enabled {
		return nil, nil
	}
	if s.Port < 0 || s.Port > 65535 {
		return nil, fmt.Errorf("MCP: a port from 0 to 65535, not %d", s.Port)
	}
	if s.Transport != "stdio" && s.Transport != "http" {
		return nil, fmt.Errorf("MCP: transport stdio or http, not %q", s.Transport)
	}
	return &s, nil
}

// MCPTool is a tool as offered: its MCP description and what it runs.
type MCPTool struct {
	Name          string
	Title         string
	Description   string
	InputSchema   map[string]any
	OutputSchema  map[string]any
	Annotations   map[string]any
	Kind          string // command, query, approval
	Domain        string
	Type          string
	AggregateType string
	Once          Once
	Options       ToolOptions
}

// ToolsOf is the tools the domains declare, checked: unique names, a known aggregate for each
// command. The approvals' domain (default mcp) is left out; it adds the mcp_approval tool when
// a tool asks for approval.
func ToolsOf(domains []*Domain, approvals string, allow ...string) ([]MCPTool, error) {
	offered := func(o *ToolOptions) bool {
		return o.Area == "" || slices.ContainsFunc(allow, func(a string) bool { return o.Area == a || strings.HasPrefix(o.Area, a+".") })
	}
	if approvals == "" {
		approvals = "mcp"
	}
	var tools []MCPTool
	approval := false
	for _, d := range domains {
		if d.Name == approvals {
			continue
		}
		for _, typ := range d.commandOrder {
			o := d.commands[typ].tool
			if o == nil || !offered(o) {
				continue
			}
			aggregate := o.Aggregate
			if aggregate == "" {
				var handling []string
				for _, a := range d.aggregates {
					if slices.Contains(a.commandTypes(), typ) {
						handling = append(handling, a.typeName())
					}
				}
				if len(handling) != 1 {
					why := "no aggregate of the domain handles it"
					if len(handling) > 1 {
						why = "several aggregates handle it"
					}
					return nil, fmt.Errorf("MCP tool %s.%s: %s: name one (Aggregate)", d.Name, typ, why)
				}
				aggregate = handling[0]
			}
			once := o.Once
			if once == "" {
				once = OnceField
			}
			if once != OnceField && once != OnceArgs && once != OnceNone {
				return nil, fmt.Errorf("MCP tool %s.%s: Once is field, args or none, not %q", d.Name, typ, once)
			}
			t, err := described(d.Name, typ, *o)
			if err != nil {
				return nil, err
			}
			if t.InputSchema, err = inputOf(o.Input, once); err != nil {
				return nil, err
			}
			t.Annotations = map[string]any{"readOnlyHint": false, "destructiveHint": o.Destructive, "idempotentHint": once != OnceNone, "openWorldHint": false}
			t.Kind, t.Domain, t.Type, t.AggregateType, t.Once = "command", d.Name, typ, aggregate, once
			tools = append(tools, t)
			approval = approval || o.Approval != nil
		}
		for _, typ := range d.queryOrder {
			o := d.queries[typ].tool
			if o == nil || !offered(o) {
				continue
			}
			t, err := described(d.Name, typ, *o)
			if err != nil {
				return nil, err
			}
			if t.InputSchema, err = inputOf(o.Input, OnceNone); err != nil {
				return nil, err
			}
			t.OutputSchema = o.Output
			t.Annotations = map[string]any{"readOnlyHint": true, "openWorldHint": false}
			t.Kind, t.Domain, t.Type, t.Once = "query", d.Name, typ, OnceNone
			tools = append(tools, t)
		}
	}
	if approval {
		o := ToolOptions{
			Description: "How a call that needed a person's approval stands: pending, declined, or carried out with its result. Ask again later while it is pending.",
			Title:       "Approval status",
			Name:        ApprovalTool,
			Input: map[string]any{"type": "object", "properties": map[string]any{
				"approval_id": map[string]any{"type": "string", "description": "The ID the tool answered with."},
			}, "required": []any{"approval_id"}, "additionalProperties": false},
		}
		t, _ := described(approvals, "GetApproval", o)
		t.InputSchema = o.Input
		t.Annotations = map[string]any{"readOnlyHint": true, "openWorldHint": false}
		t.Kind, t.Domain, t.Type, t.Once = "approval", approvals, "GetApproval", OnceNone
		tools = append(tools, t)
	}
	seen := map[string]bool{}
	for _, t := range tools {
		if !toolName.MatchString(t.Name) {
			return nil, fmt.Errorf("MCP tool name %q: letters, digits, _ and -, up to 64 (set Name)", t.Name)
		}
		if seen[t.Name] {
			return nil, fmt.Errorf("MCP: two tools are named %s (set Name on one)", t.Name)
		}
		seen[t.Name] = true
	}
	return tools, nil
}

func described(domain, typ string, o ToolOptions) (MCPTool, error) {
	if strings.TrimSpace(o.Description) == "" {
		return MCPTool{}, fmt.Errorf("MCP tool %s.%s: a description, for the model", domain, typ)
	}
	name := o.Name
	if name == "" {
		name = domain + "_" + typ
	}
	return MCPTool{Name: name, Title: o.Title, Description: o.Description, Options: o}, nil
}

// inputOf is the input schema as offered: an object, with request_id for OnceField.
func inputOf(input map[string]any, once Once) (map[string]any, error) {
	s := map[string]any{"type": "object"}
	for k, v := range input {
		s[k] = v
	}
	if s["type"] != "object" {
		return nil, errors.New("an MCP tool's input is an object schema")
	}
	if once != OnceField {
		return s, nil
	}
	properties := map[string]any{}
	if p, ok := s["properties"].(map[string]any); ok {
		for k, v := range p {
			properties[k] = v
		}
	}
	if _, ok := properties[mcpRequestID]; ok {
		return nil, fmt.Errorf("an MCP tool with Once field has no input field %s of its own", mcpRequestID)
	}
	properties[mcpRequestID] = map[string]any{
		"type": "string", "minLength": 1, "maxLength": 200,
		"description": "A new unique ID for this request. Reuse the same ID only to retry this very request (after a timeout, say): it then runs once.",
	}
	s["properties"] = properties
	s["required"] = append(stringsOf(s["required"]), mcpRequestID)
	return s, nil
}

func stringsOf(v any) []string {
	switch x := v.(type) {
	case []string:
		return slices.Clone(x)
	case []any:
		var out []string
		for _, e := range x {
			if s, ok := e.(string); ok {
				out = append(out, s)
			}
		}
		return out
	}
	return nil
}

func number(v any) (float64, bool) {
	switch x := v.(type) {
	case json.Number:
		f, err := x.Float64()
		return f, err == nil
	case float64:
		return x, true
	case float32:
		return float64(x), true
	case int:
		return float64(x), true
	case int64:
		return float64(x), true
	case int32:
		return float64(x), true
	case uint64:
		return float64(x), true
	}
	return 0, false
}

// CheckSchema says what is wrong with value against schema (the keywords ToolOptions.Input
// lists); empty when nothing. Objects' fields are checked in the order of their names.
func CheckSchema(value any, schema map[string]any, at string) []string {
	var errs []string
	if t, ok := schema["type"]; ok {
		kinds := stringsOf(t)
		if s, ok := t.(string); ok {
			kinds = []string{s}
		}
		if !slices.ContainsFunc(kinds, func(k string) bool { return isJSONType(value, k) }) {
			return []string{fmt.Sprintf("%s: must be %s", at, strings.Join(kinds, " or "))}
		}
	}
	if c, ok := schema["const"]; ok && canonical(c) != canonical(value) {
		errs = append(errs, fmt.Sprintf("%s: must be %s", at, canonical(c)))
	}
	if e, ok := schema["enum"].([]any); ok && !slices.ContainsFunc(e, func(x any) bool { return canonical(x) == canonical(value) }) {
		var shown []string
		for _, x := range e {
			shown = append(shown, canonical(x))
		}
		errs = append(errs, fmt.Sprintf("%s: must be one of %s", at, strings.Join(shown, ", ")))
	}
	if n, ok := number(value); ok {
		if m, ok := number(schema["minimum"]); ok && n < m {
			errs = append(errs, fmt.Sprintf("%s: at least %s", at, jsNumber(m)))
		}
		if m, ok := number(schema["maximum"]); ok && n > m {
			errs = append(errs, fmt.Sprintf("%s: at most %s", at, jsNumber(m)))
		}
	}
	if s, ok := value.(string); ok {
		length := utf8.RuneCountInString(s)
		if m, ok := number(schema["minLength"]); ok && float64(length) < m {
			errs = append(errs, fmt.Sprintf("%s: at least %s characters", at, jsNumber(m)))
		}
		if m, ok := number(schema["maxLength"]); ok && float64(length) > m {
			errs = append(errs, fmt.Sprintf("%s: at most %s characters", at, jsNumber(m)))
		}
		if p, ok := schema["pattern"].(string); ok {
			if re, err := regexp.Compile(p); err == nil && !re.MatchString(s) {
				errs = append(errs, fmt.Sprintf("%s: must match %s", at, p))
			}
		}
	}
	if list, ok := value.([]any); ok {
		if m, ok := number(schema["minItems"]); ok && float64(len(list)) < m {
			errs = append(errs, fmt.Sprintf("%s: at least %s items", at, jsNumber(m)))
		}
		if m, ok := number(schema["maxItems"]); ok && float64(len(list)) > m {
			errs = append(errs, fmt.Sprintf("%s: at most %s items", at, jsNumber(m)))
		}
		if items, ok := schema["items"].(map[string]any); ok {
			for i, v := range list {
				errs = append(errs, CheckSchema(v, items, fmt.Sprintf("%s[%d]", at, i))...)
			}
		}
	}
	if object, ok := value.(map[string]any); ok {
		properties, _ := schema["properties"].(map[string]any)
		for _, name := range stringsOf(schema["required"]) {
			if v, ok := object[name]; !ok || v == nil {
				errs = append(errs, fmt.Sprintf("%s.%s: required", at, name))
			}
		}
		for _, name := range slices.Sorted(maps.Keys(object)) {
			v := object[name]
			if p, ok := properties[name].(map[string]any); ok {
				errs = append(errs, CheckSchema(v, p, at+"."+name)...)
			} else if schema["additionalProperties"] == false {
				errs = append(errs, fmt.Sprintf("%s.%s: not expected", at, name))
			} else if extra, ok := schema["additionalProperties"].(map[string]any); ok {
				errs = append(errs, CheckSchema(v, extra, at+"."+name)...)
			}
		}
	}
	return errs
}

func isJSONType(v any, kind string) bool {
	switch kind {
	case "object":
		_, ok := v.(map[string]any)
		return ok
	case "array":
		_, ok := v.([]any)
		return ok
	case "string":
		_, ok := v.(string)
		return ok
	case "integer":
		n, ok := number(v)
		return ok && n == math.Trunc(n) && !math.IsInf(n, 0)
	case "number":
		n, ok := number(v)
		return ok && !math.IsNaN(n) && !math.IsInf(n, 0)
	case "boolean":
		_, ok := v.(bool)
		return ok
	case "null":
		return v == nil
	}
	return true
}

// jsNumber formats a number as JavaScript does (2, 7.5): the same text in every SDK.
func jsNumber(f float64) string {
	if f == math.Trunc(f) && math.Abs(f) < 1e21 {
		return strconv.FormatFloat(f, 'f', -1, 64)
	}
	return strconv.FormatFloat(f, 'g', -1, 64)
}

// canonical is JSON with object keys sorted and numbers as JavaScript writes them, so equal
// arguments hash alike in every SDK.
func canonical(v any) string {
	switch x := v.(type) {
	case nil:
		return "null"
	case bool:
		return strconv.FormatBool(x)
	case string:
		var b bytes.Buffer
		enc := json.NewEncoder(&b)
		enc.SetEscapeHTML(false)
		_ = enc.Encode(x)
		return strings.TrimSuffix(b.String(), "\n")
	case []any:
		parts := make([]string, len(x))
		for i, e := range x {
			parts[i] = canonical(e)
		}
		return "[" + strings.Join(parts, ",") + "]"
	case map[string]any:
		var parts []string
		for _, k := range slices.Sorted(maps.Keys(x)) {
			parts = append(parts, canonical(k)+":"+canonical(x[k]))
		}
		return "{" + strings.Join(parts, ",") + "}"
	}
	if n, ok := number(v); ok {
		return jsNumber(n)
	}
	b, _ := json.Marshal(v)
	return string(b)
}

func digest(parts ...string) string {
	h := sha256.New()
	for _, p := range parts {
		h.Write([]byte(p))
		h.Write([]byte{0})
	}
	return hex.EncodeToString(h.Sum(nil))[:32]
}

// commandIDOf is the command ID of a tool call: the same for a retried call (Once), else new;
// the same in every SDK, so an app may move between languages.
func commandIDOf(t *MCPTool, args map[string]any, now time.Time) string {
	switch t.Once {
	case OnceField:
		return "mcp-" + digest(t.Name, fmt.Sprint(args[mcpRequestID]))
	case OnceArgs:
		data := map[string]any{}
		for k, v := range args {
			if k != mcpRequestID {
				data[k] = v
			}
		}
		return "mcp-" + digest(t.Name, canonical(data), now.UTC().Format("2006-01-02"))
	}
	return newUUID()
}

type mcpCaller struct {
	client  string
	context RequestContext
}

// MCPServer answers JSON-RPC messages with an app's tools (App.MCP); the transports call Handle.
type MCPServer struct {
	// Tools are the tools it offers.
	Tools    []MCPTool
	byName   map[string]*MCPTool
	c        *Client
	settings MCPOptions
	name     string
	version  string
	listener net.Listener
	http     *http.Server
	mu       sync.Mutex
	sessions map[string]string
	out      sync.Mutex
	// onClosed is called when stdin ends (the agent is gone): the app stops.
	onClosed func()
}

func newMCPServer(c *Client, settings MCPOptions, tools []MCPTool, name, version string) *MCPServer {
	s := &MCPServer{Tools: tools, byName: map[string]*MCPTool{}, c: c, settings: settings, name: name, version: version, sessions: map[string]string{}}
	for i := range tools {
		s.byName[tools[i].Name] = &s.Tools[i]
	}
	return s
}

// Where is where it serves, for the app's overview: stdio, or the HTTP endpoint's URL.
func (s *MCPServer) Where() string {
	if s.settings.Transport == "stdio" {
		return "stdio"
	}
	port := s.settings.Port
	if s.listener != nil {
		port = s.listener.Addr().(*net.TCPAddr).Port
	}
	return fmt.Sprintf("http://%s%s", net.JoinHostPort(s.settings.Host, strconv.Itoa(port)), s.settings.Path)
}

func (s *MCPServer) start(ctx context.Context) error {
	if s.settings.Transport == "stdio" {
		caller := &mcpCaller{}
		if s.settings.Context != nil {
			caller.context = *s.settings.Context
		}
		go func() {
			in := bufio.NewScanner(os.Stdin)
			in.Buffer(make([]byte, 64*1024), 8*1024*1024)
			for in.Scan() {
				line := slices.Clone(in.Bytes())
				if len(bytes.TrimSpace(line)) == 0 {
					continue
				}
				go func() {
					if reply := s.receive(ctx, line, caller); reply != nil {
						b, _ := json.Marshal(reply)
						s.out.Lock()
						os.Stdout.Write(append(b, '\n'))
						s.out.Unlock()
					}
				}()
			}
			if s.onClosed != nil {
				s.onClosed()
			}
		}()
		return nil
	}
	l, err := net.Listen("tcp", net.JoinHostPort(s.settings.Host, strconv.Itoa(s.settings.Port)))
	if err != nil {
		return err
	}
	s.listener = l
	s.http = &http.Server{Handler: http.HandlerFunc(s.serve), ReadHeaderTimeout: 10 * time.Second}
	go func() { _ = s.http.Serve(l) }()
	return nil
}

func (s *MCPServer) stop() {
	if s.http != nil {
		_ = s.http.Close()
	}
}

func (s *MCPServer) receive(ctx context.Context, text []byte, caller *mcpCaller) map[string]any {
	var message any
	dec := json.NewDecoder(bytes.NewReader(text))
	dec.UseNumber()
	if err := dec.Decode(&message); err != nil {
		return map[string]any{"jsonrpc": "2.0", "id": nil, "error": map[string]any{"code": -32700, "message": "not JSON"}}
	}
	m, ok := message.(map[string]any)
	if !ok {
		return map[string]any{"jsonrpc": "2.0", "id": nil, "error": map[string]any{"code": -32600, "message": "one JSON-RPC message per request (no batches)"}}
	}
	return s.Handle(ctx, m, caller)
}

// Handle answers one JSON-RPC message; nil for a notification or a response.
func (s *MCPServer) Handle(ctx context.Context, message map[string]any, caller *mcpCaller) map[string]any {
	method, ok := message["method"].(string)
	id, hasID := message["id"]
	if !ok || !hasID || id == nil {
		return nil
	}
	params, _ := message["params"].(map[string]any)
	reply := func(result any) map[string]any { return map[string]any{"jsonrpc": "2.0", "id": id, "result": result} }
	fail := func(code int, text string) map[string]any {
		return map[string]any{"jsonrpc": "2.0", "id": id, "error": map[string]any{"code": code, "message": text}}
	}
	switch method {
	case "initialize":
		asked, _ := params["protocolVersion"].(string)
		if info, ok := params["clientInfo"].(map[string]any); ok {
			if name, _ := info["name"].(string); name != "" {
				caller.client = name
				if v, _ := info["version"].(string); v != "" {
					caller.client += " " + v
				}
			}
		}
		version := MCPVersions[0]
		if slices.Contains(MCPVersions, asked) {
			version = asked
		}
		result := map[string]any{
			"protocolVersion": version,
			"capabilities":    map[string]any{"tools": map[string]any{"listChanged": false}},
			"serverInfo":      map[string]any{"name": s.name, "version": s.version},
		}
		if s.settings.Instructions != "" {
			result["instructions"] = s.settings.Instructions
		}
		return reply(result)
	case "ping":
		return reply(map[string]any{})
	case "tools/list":
		list := []any{}
		for _, t := range s.Tools {
			entry := map[string]any{"name": t.Name, "description": t.Description, "inputSchema": t.InputSchema, "annotations": t.Annotations}
			if t.Title != "" {
				entry["title"] = t.Title
			}
			if t.OutputSchema != nil {
				entry["outputSchema"] = t.OutputSchema
			}
			list = append(list, entry)
		}
		return reply(map[string]any{"tools": list})
	case "tools/call":
		name, _ := params["name"].(string)
		t := s.byName[name]
		if t == nil {
			return fail(-32602, fmt.Sprintf("no tool %q", params["name"]))
		}
		args := map[string]any{}
		if a, ok := params["arguments"]; ok && a != nil {
			m, ok := a.(map[string]any)
			if !ok {
				return reply(refusal("invalid_input", "the arguments are an object"))
			}
			args = m
		}
		return reply(s.call(ctx, t, args, caller))
	}
	return fail(-32601, "no method "+method)
}

func answer(structured map[string]any, text string) map[string]any {
	if text == "" {
		b, _ := json.Marshal(structured)
		text = string(b)
	}
	return map[string]any{"content": []any{map[string]any{"type": "text", "text": text}}, "structuredContent": structured}
}

func refusal(code, message string) map[string]any {
	return map[string]any{
		"content":           []any{map[string]any{"type": "text", "text": code + ": " + message}},
		"structuredContent": map[string]any{"code": code, "message": message},
		"isError":           true,
	}
}

func outcomeAnswer(o Outcome) map[string]any {
	if !o.Committed {
		return refusal(o.Code, o.Message)
	}
	events := []any{}
	var position any
	for _, e := range o.Events {
		entry := map[string]any{"type": e.Type, "aggregateType": e.AggregateType, "aggregateId": e.AggregateID, "data": e.Data}
		if len(e.Redacted) > 0 {
			entry["redacted"] = e.Redacted
		}
		events = append(events, entry)
		position = e.Position
	}
	return answer(map[string]any{"committed": true, "events": events, "position": position}, "")
}

// plain is the input as the application's functions get it: numbers as float64.
func plain(v any) map[string]any {
	b, _ := json.Marshal(v)
	var out map[string]any
	_ = json.Unmarshal(b, &out)
	return out
}

func (s *MCPServer) call(ctx context.Context, t *MCPTool, args map[string]any, caller *mcpCaller) (result map[string]any) {
	if errs := CheckSchema(args, t.InputSchema, "input"); len(errs) > 0 {
		return refusal("invalid_input", strings.Join(errs, "; "))
	}
	rc := RequestContext{}
	if s.settings.Context != nil {
		rc = *s.settings.Context
	}
	who := caller.context
	for _, f := range []struct {
		to   *string
		from string
	}{
		{&rc.SenderTenant, who.SenderTenant}, {&rc.SenderIdentity, who.SenderIdentity}, {&rc.SenderAccount, who.SenderAccount},
		{&rc.SenderSession, who.SenderSession}, {&rc.OnBehalfOf, who.OnBehalfOf}, {&rc.CorrelationID, who.CorrelationID},
		{&rc.TraceID, who.TraceID},
	} {
		if f.from != "" {
			*f.to = f.from
		}
	}
	attributes := map[string]string{}
	for k, v := range rc.Attributes {
		attributes[k] = v
	}
	for k, v := range who.Attributes {
		attributes[k] = v
	}
	attributes["mcp.tool"] = t.Name
	if caller.client != "" {
		attributes["mcp.client"] = caller.client
	}
	rc.Attributes = attributes
	// The call runs in the person's tenant, if their context names one; else in the client's.
	tenant := rc.SenderTenant
	failed := func(err error) map[string]any {
		var rejected *Rejected
		var notSettled *NotSettled
		switch {
		case errors.As(err, &notSettled):
			return outcomeAnswer(notSettled.Outcome)
		case errors.As(err, &rejected):
			return refusal(rejected.Code, rejected.Message)
		}
		return refusal("unavailable", err.Error())
	}
	if t.Kind == "approval" {
		raw, err := s.c.Query(ctx, Query{Domain: s.settings.Approvals, Type: "GetApproval", Data: map[string]any{"id": fmt.Sprint(args["approval_id"])}, Context: &rc, Tenant: tenant})
		if err != nil {
			return failed(err)
		}
		row := map[string]any{}
		if err := json.Unmarshal(raw, &row); err != nil || row == nil {
			return refusal("not_found", fmt.Sprintf("no approval %v", args["approval_id"]))
		}
		return answer(row, "")
	}
	data := map[string]any{}
	for k, v := range args {
		if k != mcpRequestID {
			data[k] = v
		}
	}
	if t.Kind == "query" {
		raw, err := s.c.Query(ctx, Query{Domain: t.Domain, Type: t.Type, Data: data, Context: &rc, Tenant: tenant})
		if err != nil {
			return failed(err)
		}
		// An object goes on as the read model wrote it, its fields in their order.
		if trimmed := bytes.TrimSpace(raw); len(trimmed) > 0 && trimmed[0] == '{' {
			return map[string]any{"content": []any{map[string]any{"type": "text", "text": string(trimmed)}}, "structuredContent": json.RawMessage(trimmed)}
		}
		var answered any
		dec := json.NewDecoder(bytes.NewReader(raw))
		dec.UseNumber()
		_ = dec.Decode(&answered)
		return answer(map[string]any{"result": answered}, "")
	}
	commandID := commandIDOf(t, args, time.Now())
	input := plain(data)
	var aggregateID string
	switch {
	case t.Options.AggregateID != nil:
		aggregateID = t.Options.AggregateID(input)
	case t.Options.AggregateIDField != "":
		aggregateID, _ = data[t.Options.AggregateIDField].(string)
	default:
		if v, ok := data["id"].(string); ok && v != "" {
			aggregateID = v
		} else {
			aggregateID = t.AggregateType + "-" + strings.TrimPrefix(commandID, "mcp-")[:16]
		}
	}
	if aggregateID == "" {
		return refusal("invalid_input", "the input names no aggregate (its ID)")
	}
	if t.Options.Approval != nil {
		if reason := t.Options.Approval(input); reason != "" {
			return s.hold(ctx, t, map[string]any{
				"domain": t.Domain, "aggregateType": t.AggregateType, "aggregateId": aggregateID, "type": t.Type, "data": data, "id": commandID,
			}, reason, &rc, tenant)
		}
	}
	o, err := s.c.Submit(ctx, Command{Domain: t.Domain, AggregateType: t.AggregateType, AggregateID: aggregateID, Type: t.Type, Data: data, ID: commandID, Context: &rc, Tenant: tenant})
	if err != nil {
		return failed(err)
	}
	return outcomeAnswer(o)
}

// hold records the call for a person to approve; the model gets its ID.
func (s *MCPServer) hold(ctx context.Context, t *MCPTool, command map[string]any, reason string, rc *RequestContext, tenant string) map[string]any {
	id := "a-" + strings.TrimPrefix(command["id"].(string), "mcp-")[:24]
	o, err := s.c.Submit(ctx, Command{
		Domain: s.settings.Approvals, AggregateType: "approval", AggregateID: id, Type: "Request", ID: command["id"].(string) + "-approval",
		Data: map[string]any{"tool": t.Name, "reason": reason, "command": command}, Context: rc, Tenant: tenant,
	})
	if err != nil {
		return refusal("unavailable", err.Error())
	}
	if !o.Committed && o.Code != "approval_exists" {
		return refusal(o.Code, o.Message)
	}
	return answer(map[string]any{"approval_id": id, "state": "pending", "reason": reason},
		fmt.Sprintf("Not carried out yet: %s. A person has to approve it. Approval ID: %s. Ask %s with this ID how it stands; do not call the tool again for it.", reason, id, ApprovalTool))
}

// serve is the Streamable HTTP transport, JSON answers only (no server-sent stream).
func (s *MCPServer) serve(w http.ResponseWriter, r *http.Request) {
	send := func(status int, body any) {
		if body != nil {
			w.Header().Set("content-type", "application/json")
		}
		w.WriteHeader(status)
		if body != nil {
			_ = json.NewEncoder(w).Encode(body)
		}
	}
	if r.URL.Path != s.settings.Path {
		send(404, map[string]any{"error": "not found"})
		return
	}
	// Against DNS rebinding: a browser's request comes with its origin, which must be allowed.
	if o := r.Header.Get("origin"); o != "" && !slices.Contains(s.settings.Origins, o) {
		send(403, map[string]any{"error": "origin not allowed"})
		return
	}
	switch r.Method {
	case http.MethodPost:
	case http.MethodDelete:
		if id := r.Header.Get("mcp-session-id"); id != "" {
			s.mu.Lock()
			delete(s.sessions, id)
			s.mu.Unlock()
		}
		send(200, nil)
		return
	default:
		w.Header().Set("allow", "POST, DELETE")
		send(405, nil)
		return
	}
	if v := r.Header.Get("mcp-protocol-version"); v != "" && !slices.Contains(MCPVersions, v) {
		send(400, map[string]any{"error": fmt.Sprintf("protocol version %s is not supported", v)})
		return
	}
	caller := &mcpCaller{}
	if s.settings.Authenticate != nil {
		who, err := s.settings.Authenticate(r)
		if err != nil || who == nil {
			msg := "not authenticated"
			if err != nil && err.Error() != "" {
				msg = err.Error()
			}
			send(401, map[string]any{"error": msg})
			return
		}
		caller.context = *who
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, 4*1024*1024+1))
	if err != nil {
		send(400, map[string]any{"error": err.Error()})
		return
	}
	if len(body) > 4*1024*1024 {
		send(413, map[string]any{"error": "the request is too large"})
		return
	}
	session := r.Header.Get("mcp-session-id")
	if session != "" {
		s.mu.Lock()
		caller.client = s.sessions[session]
		s.mu.Unlock()
	}
	var message any
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	if err := dec.Decode(&message); err != nil {
		send(400, map[string]any{"jsonrpc": "2.0", "id": nil, "error": map[string]any{"code": -32700, "message": "not JSON"}})
		return
	}
	m, ok := message.(map[string]any)
	if !ok {
		send(400, map[string]any{"jsonrpc": "2.0", "id": nil, "error": map[string]any{"code": -32600, "message": "one JSON-RPC message per request (no batches)"}})
		return
	}
	reply := s.Handle(r.Context(), m, caller)
	if m["method"] == "initialize" && reply != nil && reply["result"] != nil {
		session = newUUID()
		s.mu.Lock()
		// Sessions only name the client for the record; a few thousand at most are remembered.
		if len(s.sessions) >= 4096 {
			for k := range s.sessions {
				delete(s.sessions, k)
				break
			}
		}
		s.sessions[session] = caller.client
		s.mu.Unlock()
		w.Header().Set("mcp-session-id", session)
	}
	if reply == nil {
		send(202, nil)
		return
	}
	send(200, reply)
}

// --- Approvals ---------------------------------------------------------------------------------

// ApprovalRow is an approval as GetApproval answers it (and mcp_approval tells the model).
type ApprovalRow struct {
	ID          string         `json:"id"`
	State       string         `json:"state"` // pending, approved, declined, carried_out, failed
	Tool        string         `json:"tool"`
	Reason      string         `json:"reason"`
	RequestedBy *string        `json:"requested_by"`
	RequestedAt string         `json:"requested_at"`
	DecidedBy   *string        `json:"decided_by"`
	Note        *string        `json:"note"`
	Result      map[string]any `json:"result"`
}

type approvalState struct {
	State   string         `json:"state"`
	Command map[string]any `json:"command,omitempty"`
	As      *requester     `json:"as,omitempty"`
	Tool    string         `json:"tool,omitempty"`
}

// requester is who asked for a held call, as their request named them: the approved command
// runs so.
type requester struct {
	Tenant   *string `json:"tenant"`
	Identity *string `json:"identity"`
	Account  *string `json:"account"`
	Session  *string `json:"session"`
	Bypass   bool    `json:"bypass,omitempty"`
}

func nonEmpty(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

// ApprovalsDomain is the approvals of an app's MCP tools (ToolOptions.Approval), as a domain of
// their own (default mcp): the aggregate approval (Request, Approve, Decline, Finish), the read
// model <name>-approvals (GetApproval {id}, ListApprovals {state}) and the reactor
// <name>-runner, which carries out an approved command (with its own command ID, so once) as the
// person who asked for it (their tenant, identity, account and session, as their request named
// them: a middleware decides it as theirs, and refuses it if their session ended meanwhile), and
// records how it went (the approver in attributes["<name>.approved_by"]). The view keeps each tenant's approvals apart. Client.App adds it when a tool asks for approval. The held command's data
// is kept in the vault and erased once it is carried out or declined: the command itself then
// holds it. Your middleware decides who may approve (<name>.Approve), and the approver also needs
// <name>.Finish: the runner records how it went in their name.
func ApprovalsDomain(name string) *Domain {
	if name == "" {
		name = "mcp"
	}
	d := NewDomain(name)
	subject := func(_ map[string]any, id string) string { return name + "-approval:" + id }
	d.Event("ApprovalRequested", 1).Personal([]string{"command"}, subject)
	d.Event("ApprovalGranted", 1).Personal([]string{"command"}, subject)
	d.Event("ApprovalClosed", 1).Erases(subject)
	a := NewAggregate(d, "approval", approvalState{State: "none"})
	Apply(a, "ApprovalRequested", func(_ *ApplyContext, s *approvalState, data struct {
		Command map[string]any `json:"command"`
		As      *requester     `json:"as"`
		Tool    string         `json:"tool"`
	}) {
		*s = approvalState{State: "pending", Command: data.Command, As: data.As, Tool: data.Tool}
	})
	Apply(a, "ApprovalGranted", func(_ *ApplyContext, s *approvalState, _ json.RawMessage) { s.State = "granted" })
	Apply(a, "ApprovalDeclined", func(_ *ApplyContext, s *approvalState, _ json.RawMessage) { s.State = "declined" })
	Apply(a, "ApprovalCarriedOut", func(_ *ApplyContext, s *approvalState, _ json.RawMessage) { s.State = "done" })
	Apply(a, "ApprovalClosed", func(_ *ApplyContext, s *approvalState, _ json.RawMessage) { s.Command = nil })
	undecided := func(s approvalState) error {
		if s.State == "none" {
			return Reject("not_found", "no such approval")
		}
		if s.State != "pending" {
			return Reject("decided", "this approval is decided already")
		}
		return nil
	}
	type note struct {
		Note *string `json:"note"`
	}
	Handle(a, "Request", func(ctx *CommandContext, s approvalState, data map[string]any) ([]NewEvent, error) {
		if s.State != "none" {
			return nil, Reject("approval_exists", "this approval exists already")
		}
		r := ctx.Request
		as := requester{Tenant: nonEmpty(r.SenderTenant), Identity: nonEmpty(r.SenderIdentity), Account: nonEmpty(r.SenderAccount),
			Session: nonEmpty(r.SenderSession), Bypass: r.BypassAuthorization}
		return Events(Event("ApprovalRequested", map[string]any{
			"tool": data["tool"], "reason": data["reason"], "command": data["command"], "by": nonEmpty(r.SenderIdentity), "as": as,
		})), nil
	})
	Handle(a, "Approve", func(ctx *CommandContext, s approvalState, data note) ([]NewEvent, error) {
		if err := undecided(s); err != nil {
			return nil, err
		}
		return Events(Event("ApprovalGranted", map[string]any{"by": nonEmpty(ctx.Request.SenderIdentity), "note": data.Note, "command": s.Command,
			"requested_as": s.As, "tool": nonEmpty(s.Tool)})), nil
	})
	Handle(a, "Decline", func(ctx *CommandContext, s approvalState, data note) ([]NewEvent, error) {
		if err := undecided(s); err != nil {
			return nil, err
		}
		return Events(
			Event("ApprovalDeclined", map[string]any{"by": nonEmpty(ctx.Request.SenderIdentity), "note": data.Note}),
			Event("ApprovalClosed", map[string]any{}),
		), nil
	})
	Handle(a, "Finish", func(_ *CommandContext, s approvalState, data map[string]any) ([]NewEvent, error) {
		if s.State != "granted" {
			return nil, Reject("not_granted", "this approval is not granted")
		}
		return Events(Event("ApprovalCarriedOut", data), Event("ApprovalClosed", map[string]any{})), nil
	})

	// Per tenant: tenant|id.
	var mu sync.Mutex
	rows := map[string]*ApprovalRow{}
	order := []string{}
	keyOf := func(tenant, id string) string { return tenant + "|" + id }
	view := d.ReadModel(name + "-approvals")
	On(view, "ApprovalRequested", func(ctx *ListenerContext, data struct {
		Tool   string  `json:"tool"`
		Reason string  `json:"reason"`
		By     *string `json:"by"`
	}) error {
		mu.Lock()
		defer mu.Unlock()
		id := ctx.Event.AggregateID
		key := keyOf(ctx.Event.Tenant, id)
		if rows[key] == nil {
			order = append(order, key)
		}
		rows[key] = &ApprovalRow{ID: id, State: "pending", Tool: data.Tool, Reason: data.Reason, RequestedBy: data.By,
			RequestedAt: ctx.Event.CreatedAt.UTC().Format("2006-01-02T15:04:05.000Z")}
		return nil
	})
	decide := func(state string) func(*ListenerContext, struct {
		By   *string `json:"by"`
		Note *string `json:"note"`
	}) error {
		return func(ctx *ListenerContext, data struct {
			By   *string `json:"by"`
			Note *string `json:"note"`
		}) error {
			mu.Lock()
			defer mu.Unlock()
			if r := rows[keyOf(ctx.Event.Tenant, ctx.Event.AggregateID)]; r != nil {
				r.State, r.DecidedBy, r.Note = state, data.By, data.Note
			}
			return nil
		}
	}
	On(view, "ApprovalGranted", decide("approved"))
	On(view, "ApprovalDeclined", decide("declined"))
	On(view, "ApprovalCarriedOut", func(ctx *ListenerContext, data map[string]any) error {
		mu.Lock()
		defer mu.Unlock()
		if r := rows[keyOf(ctx.Event.Tenant, ctx.Event.AggregateID)]; r != nil {
			r.State = "failed"
			if c, _ := data["committed"].(bool); c {
				r.State = "carried_out"
			}
			r.Result = data
		}
		return nil
	})
	Answer(view, "GetApproval", func(q *QueryContext, data struct {
		ID string `json:"id"`
	}) (*ApprovalRow, error) {
		mu.Lock()
		defer mu.Unlock()
		if r := rows[keyOf(q.Tenant, data.ID)]; r != nil {
			copied := *r
			return &copied, nil
		}
		return nil, nil
	})
	Answer(view, "ListApprovals", func(q *QueryContext, data struct {
		State string `json:"state"`
	}) ([]ApprovalRow, error) {
		mu.Lock()
		defer mu.Unlock()
		out := []ApprovalRow{}
		for _, key := range order {
			if !strings.HasPrefix(key, q.Tenant+"|") {
				continue
			}
			if r := rows[key]; data.State == "" || r.State == data.State {
				out = append(out, *r)
			}
		}
		return out, nil
	})

	runner := d.Reactor(name + "-runner")
	On(runner, "ApprovalGranted", func(ctx *ListenerContext, data struct {
		Command *struct {
			Domain        string          `json:"domain"`
			AggregateType string          `json:"aggregateType"`
			AggregateID   string          `json:"aggregateId"`
			Type          string          `json:"type"`
			Data          json.RawMessage `json:"data"`
			ID            string          `json:"id"`
		} `json:"command"`
		By          *string    `json:"by"`
		RequestedAs *requester `json:"requested_as"`
		Tool        *string    `json:"tool"`
	}) error {
		held := data.Command
		if held == nil {
			return nil // erased before it ran: nothing left to do
		}
		// As the person who asked for it (the agent worked for them); the approver is on record.
		rc := ctx.Follow()
		attributes := map[string]string{}
		for k, v := range rc.Attributes {
			attributes[k] = v
		}
		attributes[name+".approval"] = ctx.Event.AggregateID
		if data.By != nil && *data.By != "" {
			attributes[name+".approved_by"] = *data.By
		}
		if data.Tool != nil && *data.Tool != "" {
			attributes["mcp.tool"] = *data.Tool
		}
		rc.Attributes = attributes
		if as := data.RequestedAs; as != nil {
			text := func(p *string) string {
				if p == nil {
					return ""
				}
				return *p
			}
			rc.SenderTenant, rc.SenderIdentity, rc.SenderAccount, rc.SenderSession = text(as.Tenant), text(as.Identity), text(as.Account), text(as.Session)
			rc.OnBehalfOf, rc.BypassAuthorization = "", as.Bypass
		}
		result := map[string]any{"committed": true}
		events, err := ctx.Submit(Command{Domain: held.Domain, AggregateType: held.AggregateType, AggregateID: held.AggregateID, Type: held.Type,
			Data: held.Data, ID: held.ID, Context: &rc})
		var rejected *Rejected
		switch {
		case errors.As(err, &rejected):
			result = map[string]any{"committed": false, "code": rejected.Code, "message": rejected.Message}
		case err != nil:
			return err
		case len(events) > 0:
			result["position"] = events[len(events)-1].Position
		}
		_, err = ctx.Submit(Command{Domain: name, AggregateType: "approval", AggregateID: ctx.Event.AggregateID, Type: "Finish", Data: result, ID: held.ID + "-finished"})
		return err
	})
	return d
}

// ApprovalOptions say who decides a held tool call (Approve, Decline) and where.
type ApprovalOptions struct {
	// A note for the record and the model.
	Note string
	// The person who decides (SenderIdentity); your middleware decides who may.
	Context *RequestContext
	// The approvals' domain; default mcp.
	Domain string
	// The approval's tenant; default the client's.
	Tenant string
}

// Approve approves a held tool call (ToolOptions.Approval): the command then runs. The outcome
// is rejected (decided) if it was decided already.
func Approve(ctx context.Context, c *Client, id string, o ApprovalOptions) (Outcome, error) {
	return decideApproval(ctx, c, id, "Approve", o)
}

// Decline declines a held tool call: it never runs. See Approve.
func Decline(ctx context.Context, c *Client, id string, o ApprovalOptions) (Outcome, error) {
	return decideApproval(ctx, c, id, "Decline", o)
}

func decideApproval(ctx context.Context, c *Client, id, typ string, o ApprovalOptions) (Outcome, error) {
	domain := o.Domain
	if domain == "" {
		domain = "mcp"
	}
	return c.Submit(ctx, Command{Domain: domain, AggregateType: "approval", AggregateID: id, Type: typ, Tenant: o.Tenant,
		Data: map[string]any{"note": nonEmpty(o.Note)}, Context: o.Context})
}

// --- The kernel's events and process cases ----------------------------------------------------

// EventRow is an event as the kernable read model answers it: its vault fields null, named in
// Redacted.
type EventRow struct {
	Position      uint64          `json:"position"`
	Type          string          `json:"type"`
	AggregateType string          `json:"aggregateType"`
	AggregateID   string          `json:"aggregateId"`
	Data          json.RawMessage `json:"data"`
	Redacted      []string        `json:"redacted,omitempty"`
	At            string          `json:"at"`
	// Who sent the command that caused it (SenderIdentity), if anyone.
	By     *string `json:"by"`
	tenant string
}

// CaseRow is a process case as GetCase and ListCases answer it, from its events.
type CaseRow struct {
	Process      string     `json:"process"`
	CaseID       string     `json:"caseId"`
	Key          string     `json:"key"`
	State        string     `json:"state"` // running, incident, ended, cancelled
	Step         *string    `json:"step"`
	WaitingUntil *string    `json:"waitingUntil"`
	Incident     *Incident  `json:"incident"`
	End          *string    `json:"end"`
	StartedAt    string     `json:"startedAt"`
	EndedAt      *string    `json:"endedAt"`
	Steps        []CaseStep `json:"steps"`
}

// Incident is why a case stopped.
type Incident struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// CaseStep is a step a case completed.
type CaseStep struct {
	Step    string  `json:"step"`
	Outcome string  `json:"outcome"`
	Next    *string `json:"next"`
	At      string  `json:"at"`
}

const maxRows = 200

func limitOf(n int) int {
	if n <= 0 {
		return 50
	}
	return min(n, maxRows)
}

func isoTime(t time.Time) string { return t.UTC().Format("2006-01-02T15:04:05.000Z") }

func timeArg(s string) (time.Time, bool) {
	if s == "" {
		return time.Time{}, false
	}
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		t, err = time.Parse("2006-01-02", s)
	}
	return t, err == nil
}

// EventsDomain is the kernable read model: every event the app's key may read, in memory, with
// the vault's values left out (null, named in Redacted), answering GetEvents (one aggregate's
// history), FindEvents (the tenant's events by type and time), GetCase and ListCases (process
// cases, from their events). Each query is a query like any other: the kernel puts it through the
// middleware, which decides per person (the kit: tenant, identity, permission; GetEvents carries
// the aggregate as its target, so relations apply). Its tools come with MCP; without a middleware
// they are offered only over stdio or on a loopback address unless allowed (Allow: kernable). It
// rebuilds from the first event on every start. area: the tools' area ("" for none).
func EventsDomain(area string) *Domain {
	d := NewDomain("kernable")
	var mu sync.Mutex
	events := map[uint64]*EventRow{}
	byAggregate := map[string][]uint64{}
	byTenant := map[string][]uint64{}
	cases := map[string][]string{}
	view := d.ReadModel("kernable-events")
	On(view, "*", func(ctx *ListenerContext, data json.RawMessage) error {
		e := ctx.Event
		mu.Lock()
		defer mu.Unlock()
		aggregateType := e.Domain + "." + e.AggregateType
		row := &EventRow{Position: e.Position, Type: e.Domain + "." + e.Type, AggregateType: aggregateType, AggregateID: e.AggregateID,
			Data: data, Redacted: e.Redacted, At: isoTime(e.CreatedAt), By: nonEmpty(e.Request.SenderIdentity), tenant: e.Tenant}
		events[e.Position] = row
		key := e.Tenant + "|" + aggregateType + "|" + e.AggregateID
		byAggregate[key] = append(byAggregate[key], e.Position)
		byTenant[e.Tenant] = append(byTenant[e.Tenant], e.Position)
		if e.Domain == "process" {
			k := e.Tenant + "|" + e.AggregateType
			if !slices.Contains(cases[k], e.AggregateID) {
				cases[k] = append(cases[k], e.AggregateID)
			}
		}
		return nil
	}, Raw(), Sealed())
	Answer(view, "GetEvents", func(qry *QueryContext, q struct {
		AggregateType string `json:"aggregateType"`
		AggregateID   string `json:"aggregateId"`
		After         uint64 `json:"after"`
		Limit         int    `json:"limit"`
	}) (map[string]any, error) {
		mu.Lock()
		defer mu.Unlock()
		var positions []uint64
		for _, p := range byAggregate[qry.Tenant+"|"+q.AggregateType+"|"+q.AggregateID] {
			if p > q.After {
				positions = append(positions, p)
			}
		}
		page := []*EventRow{}
		for _, p := range positions[:min(len(positions), limitOf(q.Limit))] {
			page = append(page, events[p])
		}
		out := map[string]any{"events": page}
		if len(positions) > len(page) {
			out["next"] = page[len(page)-1].Position
		}
		return out, nil
	})
	Answer(view, "FindEvents", func(qry *QueryContext, q struct {
		Type          string  `json:"type"`
		AggregateType string  `json:"aggregateType"`
		Since         string  `json:"since"`
		Until         string  `json:"until"`
		Before        *uint64 `json:"before"`
		Limit         int     `json:"limit"`
	}) (map[string]any, error) {
		mu.Lock()
		defer mu.Unlock()
		since, hasSince := timeArg(q.Since)
		until, hasUntil := timeArg(q.Until)
		limit := limitOf(q.Limit)
		found := []*EventRow{}
		out := map[string]any{}
		positions := byTenant[qry.Tenant]
		for i := len(positions) - 1; i >= 0; i-- {
			row := events[positions[i]]
			if q.Before != nil && row.Position >= *q.Before {
				continue
			}
			if q.Type != "" && q.Type != row.Type && !(strings.HasSuffix(q.Type, ".*") && strings.HasPrefix(row.Type, strings.TrimSuffix(q.Type, "*"))) {
				continue
			}
			if q.AggregateType != "" && q.AggregateType != row.AggregateType {
				continue
			}
			at, _ := time.Parse("2006-01-02T15:04:05.000Z", row.At)
			if (hasSince && at.Before(since)) || (hasUntil && at.After(until)) {
				continue
			}
			if len(found) == limit {
				out["next"] = found[len(found)-1].Position
				break
			}
			found = append(found, row)
		}
		out["events"] = found
		return out, nil
	})
	caseOf := func(tenant, process, caseID string) *CaseRow {
		positions := byAggregate[tenant+"|process."+process+"|"+caseID]
		if len(positions) == 0 {
			return nil
		}
		c := &CaseRow{Process: process, CaseID: caseID, State: "running", StartedAt: events[positions[0]].At, Steps: []CaseStep{}}
		for _, p := range positions {
			e := events[p]
			var data map[string]any
			_ = json.Unmarshal(e.Data, &data)
			text := func(k string) string { s, _ := data[k].(string); return s }
			switch e.Type {
			case "process.ProcessStarted":
				c.Key = text("key")
			case "process.StepReached":
				c.Step, c.WaitingUntil = nonEmpty(text("step")), nil
			case "process.TimerSet":
				if at, ok := data["at"].(float64); ok {
					c.WaitingUntil = nonEmpty(isoTime(time.UnixMilli(int64(at))))
				}
			case "process.StepCompleted":
				c.Steps = append(c.Steps, CaseStep{Step: text("step"), Outcome: text("outcome"), Next: nonEmpty(text("next")), At: e.At})
			case "process.IncidentRaised":
				c.State, c.Incident = "incident", &Incident{Code: text("code"), Message: text("message")}
			case "process.IncidentResolved":
				c.State, c.Incident = "running", nil
			case "process.CaseCancelled":
				c.State, c.End = "cancelled", nonEmpty(text("end"))
			case "process.ProcessEnded":
				if c.State != "cancelled" {
					c.State = "ended"
				}
				if end := text("end"); end != "" {
					c.End = &end
				}
				c.EndedAt, c.Step, c.WaitingUntil = nonEmpty(e.At), nil, nil
			}
		}
		return c
	}
	Answer(view, "GetCase", func(qry *QueryContext, q struct {
		Process string `json:"process"`
		CaseID  string `json:"caseId"`
	}) (*CaseRow, error) {
		mu.Lock()
		defer mu.Unlock()
		if c := caseOf(qry.Tenant, q.Process, q.CaseID); c != nil {
			return c, nil
		}
		return nil, Reject("not_found", fmt.Sprintf("No case %s of %s", q.CaseID, q.Process))
	})
	Answer(view, "ListCases", func(qry *QueryContext, q struct {
		Process string `json:"process"`
		Key     string `json:"key"`
		State   string `json:"state"`
		Limit   int    `json:"limit"`
	}) (map[string]any, error) {
		mu.Lock()
		defer mu.Unlock()
		ids := cases[qry.Tenant+"|"+q.Process]
		found := []*CaseRow{}
		for i := len(ids) - 1; i >= 0; i-- {
			c := caseOf(qry.Tenant, q.Process, ids[i])
			if (q.Key != "" && c.Key != q.Key) || (q.State != "" && c.State != q.State) {
				continue
			}
			c.Steps = []CaseStep{}
			found = append(found, c)
			if len(found) == limitOf(q.Limit) {
				break
			}
		}
		return map[string]any{"cases": found}, nil
	})

	qualified := map[string]any{"type": "string", "description": "Qualified: domain.type, e.g. shop.order"}
	limit := map[string]any{"type": "integer", "minimum": 1, "maximum": maxRows, "description": fmt.Sprintf("At most this many (default 50, at most %d)", maxRows)}
	process := map[string]any{"type": "string", "description": "The process, qualified: shop.fulfilment"}
	d.Query("GetEvents").Tool(ToolOptions{Area: area,
		Description: "The history of one aggregate (an order, a customer, ...): its events in order, when, and who sent the command behind each. Personal data is left out. Page on with after: next.",
		Input: map[string]any{"type": "object", "properties": map[string]any{"aggregateType": qualified, "aggregateId": map[string]any{"type": "string"},
			"after": map[string]any{"type": "integer", "minimum": 0}, "limit": limit}, "required": []any{"aggregateType", "aggregateId"}, "additionalProperties": false},
	}).target = &queryTarget{field: "aggregateId", typeField: "aggregateType"}
	d.Query("FindEvents").Tool(ToolOptions{Area: area,
		Description: "Searches the tenant's events, newest first: by type (shop.OrderPlaced, or shop.* for a domain), by aggregate type, by time (ISO dates). Personal data is left out. Page on with before: next.",
		Input: map[string]any{"type": "object", "properties": map[string]any{"type": map[string]any{"type": "string"}, "aggregateType": qualified,
			"since": map[string]any{"type": "string"}, "until": map[string]any{"type": "string"}, "before": map[string]any{"type": "integer", "minimum": 0}, "limit": limit},
			"additionalProperties": false},
	})
	d.Query("GetCase").Tool(ToolOptions{Area: area,
		Description: "Where one business process case stands: its step, what it waits for (until when), an incident, the steps so far, and how it ended.",
		Input: map[string]any{"type": "object", "properties": map[string]any{"process": process, "caseId": map[string]any{"type": "string", "description": "The case's ID: o1#1"}},
			"required": []any{"process", "caseId"}, "additionalProperties": false},
	})
	d.Query("ListCases").Tool(ToolOptions{Area: area,
		Description: "A business process's cases, newest first: by key (what a case is about, e.g. an order's ID) or state (running, incident, ended, cancelled).",
		Input: map[string]any{"type": "object", "properties": map[string]any{"process": process, "key": map[string]any{"type": "string"},
			"state": map[string]any{"enum": []any{"running", "incident", "ended", "cancelled"}}, "limit": limit},
			"required": []any{"process"}, "additionalProperties": false},
	})
	return d
}

package kernable

// MCP: the settings and KERNABLE_MCP, the tools a domain declares, input checks, command IDs
// for retried calls (the same as in the other SDKs), the protocol; then against a real kernel an
// agent orders over HTTP (recorded, once, refused over the limit, approved by a person), and an
// agent starts the app over stdio.

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"regexp"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestMCPIsOffUnlessTheAppOrKernableMCPSwitchesItOn(t *testing.T) {
	must := func(o *MCPOptions, env string) *MCPOptions {
		s, err := MCPSettings(o, env)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	if must(nil, "") != nil || must(&MCPOptions{}, "") != nil {
		t.Fatal("off by default")
	}
	on := must(&MCPOptions{Enabled: true}, "")
	if on.Transport != "http" || on.Host != "127.0.0.1" || on.Port != 7700 || on.Path != "/mcp" || on.Approvals != "mcp" {
		t.Fatalf("defaults: %+v", on)
	}
	if must(&MCPOptions{Enabled: true}, "off") != nil {
		t.Fatal("operations switch it off")
	}
	if must(nil, "stdio").Transport != "stdio" || must(nil, "http:7800").Port != 7800 {
		t.Fatal("KERNABLE_MCP")
	}
	if s := must(nil, "http:0.0.0.0:7801"); s.Host != "0.0.0.0" || s.Port != 7801 {
		t.Fatalf("host and port: %+v", s)
	}
	if must(&MCPOptions{Port: 9000}, "on").Port != 9000 {
		t.Fatal("on keeps the app's settings")
	}
	if _, err := MCPSettings(nil, "yes"); err == nil || !strings.Contains(err.Error(), "KERNABLE_MCP") {
		t.Fatal(err)
	}
	if _, err := MCPSettings(nil, "http:99999"); err == nil || !strings.Contains(err.Error(), "port") {
		t.Fatal(err)
	}
}

func mcpShop() *Domain {
	d := NewDomain("shop")
	order := NewAggregate(d, "order", struct{}{})
	Handle(order, "Place", func(_ *CommandContext, _ struct{}, _ map[string]any) ([]NewEvent, error) { return nil, nil })
	Handle(order, "Cancel", func(_ *CommandContext, _ struct{}, _ map[string]any) ([]NewEvent, error) { return nil, nil })
	d.Command("Place").Tool(ToolOptions{
		Description: "Places an order",
		Input: map[string]any{"type": "object", "properties": map[string]any{
			"sku": map[string]any{"type": "string"}, "euros": map[string]any{"type": "number", "minimum": 0},
		}, "required": []any{"sku", "euros"}},
		Approval: func(i map[string]any) string {
			if i["euros"].(float64) > 1000 {
				return "over €1,000"
			}
			return ""
		},
	})
	d.Command("Cancel").Tool(ToolOptions{Description: "Cancels an order", Once: OnceNone, AggregateIDField: "id", Destructive: true})
	Answer(d.ReadModel("orders"), "GetOrder", func(_ *QueryContext, _ map[string]any) (any, error) { return nil, nil })
	d.Query("GetOrder").Tool(ToolOptions{Description: "An order", Input: map[string]any{"type": "object", "properties": map[string]any{"id": map[string]any{"type": "string"}}}})
	return d
}

func TestOnlyDeclaredCommandsAndQueriesBecomeToolsWithRequestIDForOnceField(t *testing.T) {
	tools, err := ToolsOf([]*Domain{mcpShop()}, "")
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, tool := range tools {
		names = append(names, tool.Name+":"+tool.Kind)
	}
	// Commands in the order declared, then queries, then the approval status.
	if want := []string{"shop_Place:command", "shop_Cancel:command", "shop_GetOrder:query", "mcp_approval:approval"}; !reflect.DeepEqual(names, want) {
		t.Fatalf("tools %v, want %v", names, want)
	}
	place := tools[0]
	if place.AggregateType != "order" || !reflect.DeepEqual(place.InputSchema["required"], []string{"sku", "euros", "request_id"}) {
		t.Fatalf("place: %+v", place)
	}
	if tools[1].Annotations["destructiveHint"] != true || tools[1].InputSchema["required"] != nil {
		t.Fatalf("cancel: %+v", tools[1])
	}
	if tools[2].Annotations["readOnlyHint"] != true {
		t.Fatal("a query is read-only")
	}
}

func TestAToolOfAnAreaIsOfferedOnlyWhenTheAppNamesItsArea(t *testing.T) {
	d := NewDomain("crm")
	contact := NewAggregate(d, "contact", struct{}{})
	for _, typ := range []string{"Add", "Merge"} {
		Handle(contact, typ, func(_ *CommandContext, _ struct{}, _ map[string]any) ([]NewEvent, error) { return nil, nil })
	}
	d.Command("Add").Tool(ToolOptions{Description: "Adds a contact"})
	d.Command("Merge").Tool(ToolOptions{Description: "Merges two contacts", Area: "crm.admin"})
	names := func(areas ...string) []string {
		tools, err := ToolsOf([]*Domain{d}, "", areas...)
		if err != nil {
			t.Fatal(err)
		}
		var out []string
		for _, tool := range tools {
			out = append(out, tool.Name)
		}
		return out
	}
	if got := names(); !reflect.DeepEqual(got, []string{"crm_Add"}) {
		t.Fatal(got)
	}
	if got := names("crm.admin"); !reflect.DeepEqual(got, []string{"crm_Add", "crm_Merge"}) {
		t.Fatal(got)
	}
}

func TestAToolNeedsADescriptionOneAggregateAndAUniqueValidName(t *testing.T) {
	d := NewDomain("shop")
	for _, name := range []string{"a", "b"} {
		Handle(NewAggregate(d, name, struct{}{}), "Do", func(_ *CommandContext, _ struct{}, _ map[string]any) ([]NewEvent, error) { return nil, nil })
	}
	d.Command("Do").Tool(ToolOptions{Description: "Does it"})
	if _, err := ToolsOf([]*Domain{d}, ""); err == nil || !strings.Contains(err.Error(), "several aggregates") {
		t.Fatal(err)
	}
	d.Command("Do").Tool(ToolOptions{Description: "Does it", Aggregate: "a"})
	if tools, err := ToolsOf([]*Domain{d}, ""); err != nil || tools[0].AggregateType != "a" {
		t.Fatal("declared again: the same declaration", err)
	}
	d.Command("Nothing").Tool(ToolOptions{Description: "No handler"})
	if _, err := ToolsOf([]*Domain{d}, ""); err == nil || !strings.Contains(err.Error(), "no aggregate") {
		t.Fatal(err)
	}
	e := NewDomain("x")
	Handle(NewAggregate(e, "a", struct{}{}), "Do", func(_ *CommandContext, _ struct{}, _ map[string]any) ([]NewEvent, error) { return nil, nil })
	e.Command("Do").Tool(ToolOptions{Description: " "})
	if _, err := ToolsOf([]*Domain{e}, ""); err == nil || !strings.Contains(err.Error(), "description") {
		t.Fatal(err)
	}
	e.Command("Do").Tool(ToolOptions{Description: "ok", Name: "has space"})
	if _, err := ToolsOf([]*Domain{e}, ""); err == nil || !strings.Contains(err.Error(), "letters, digits") {
		t.Fatal(err)
	}
}

func generic(t *testing.T, s string) any {
	var v any
	dec := json.NewDecoder(strings.NewReader(s))
	dec.UseNumber()
	if err := dec.Decode(&v); err != nil {
		t.Fatal(err)
	}
	return v
}

func TestInputIsCheckedAgainstTheSchemasKeywords(t *testing.T) {
	schema := generic(t, `{"type": "object", "properties": {
		"sku": {"type": "string", "minLength": 2, "pattern": "^[a-z-]+$"},
		"qty": {"type": "integer", "minimum": 1, "maximum": 10},
		"kind": {"enum": ["steel", "wood"]},
		"tags": {"type": "array", "items": {"type": "string"}, "maxItems": 2}},
		"required": ["sku", "qty"], "additionalProperties": false}`).(map[string]any)
	if errs := CheckSchema(generic(t, `{"sku": "ab", "qty": 3, "kind": "wood", "tags": ["x"]}`), schema, "input"); len(errs) != 0 {
		t.Fatal(errs)
	}
	got := CheckSchema(generic(t, `{"sku": "A", "qty": 1.5, "kind": "gold", "tags": [1, "a", "b"], "extra": true}`), schema, "input")
	want := []string{
		"input.extra: not expected",
		`input.kind: must be one of "steel", "wood"`,
		"input.qty: must be integer",
		"input.sku: at least 2 characters",
		"input.sku: must match ^[a-z-]+$",
		"input.tags: at most 2 items",
		"input.tags[0]: must be string",
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %q", got)
	}
	if got := CheckSchema(map[string]any{}, schema, "input"); !reflect.DeepEqual(got, []string{"input.sku: required", "input.qty: required"}) {
		t.Fatal(got)
	}
	if got := CheckSchema([]any{}, schema, "input"); !reflect.DeepEqual(got, []string{"input: must be object"}) {
		t.Fatal(got)
	}
}

func TestARetriedCallIsTheSameCommandTheSameInEverySDK(t *testing.T) {
	tools, _ := ToolsOf([]*Domain{mcpShop()}, "")
	place, cancel := tools[0], tools[1]
	// The same IDs as the TypeScript and Python SDKs compute (their tests hold them too).
	if id := commandIDOf(&place, map[string]any{"sku": "a", "request_id": "r1"}, time.Now()); id != "mcp-54407fa335688aaa4dadcd6f679e5902" {
		t.Fatal(id)
	}
	place.Once = OnceArgs
	day := time.Date(2026, 11, 30, 8, 0, 0, 0, time.UTC)
	args := generic(t, `{"sku": "ä", "qty": 2, "euros": 7.5, "tags": ["x", null], "nested": {"b": 1, "a": 2}, "request_id": "ignored"}`).(map[string]any)
	if id := commandIDOf(&place, args, day); id != "mcp-855c3801138b4bec94e33c54c906266c" {
		t.Fatal(id)
	}
	if commandIDOf(&place, args, day.Add(24*time.Hour)) == commandIDOf(&place, args, day) {
		t.Fatal("another day: another command")
	}
	if commandIDOf(&cancel, nil, day) == commandIDOf(&cancel, nil, day) {
		t.Fatal("once: none")
	}
}

func TestTheProtocolInitializePingToolsListUnknownMethodsAndToolsNotifications(t *testing.T) {
	tools, _ := ToolsOf([]*Domain{mcpShop()}, "")
	settings, _ := MCPSettings(&MCPOptions{Enabled: true, Instructions: "Buy carefully"}, "")
	s := newMCPServer(nil, *settings, tools, "shop", "1.2.0")
	caller := &mcpCaller{}
	ctx := context.Background()
	init := s.Handle(ctx, generic(t, `{"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2025-06-18", "clientInfo": {"name": "claude", "version": "1"}}}`).(map[string]any), caller)
	result := init["result"].(map[string]any)
	if result["protocolVersion"] != "2025-06-18" || result["instructions"] != "Buy carefully" || caller.client != "claude 1" {
		t.Fatalf("initialize: %v, client %q", result, caller.client)
	}
	newer := s.Handle(ctx, generic(t, `{"jsonrpc": "2.0", "id": 2, "method": "initialize", "params": {"protocolVersion": "2099-01-01"}}`).(map[string]any), &mcpCaller{})
	if newer["result"].(map[string]any)["protocolVersion"] != "2025-11-25" {
		t.Fatal("an unknown version: our newest")
	}
	if !reflect.DeepEqual(s.Handle(ctx, map[string]any{"jsonrpc": "2.0", "id": 3, "method": "ping"}, caller)["result"], map[string]any{}) {
		t.Fatal("ping")
	}
	if n := len(s.Handle(ctx, map[string]any{"jsonrpc": "2.0", "id": 4, "method": "tools/list"}, caller)["result"].(map[string]any)["tools"].([]any)); n != 4 {
		t.Fatal(n)
	}
	if s.Handle(ctx, map[string]any{"jsonrpc": "2.0", "id": 5, "method": "nope"}, caller)["error"].(map[string]any)["code"] != -32601 {
		t.Fatal("unknown method")
	}
	if s.Handle(ctx, map[string]any{"jsonrpc": "2.0", "id": 6, "method": "tools/call", "params": map[string]any{"name": "nope"}}, caller)["error"].(map[string]any)["code"] != -32602 {
		t.Fatal("unknown tool")
	}
	if s.Handle(ctx, map[string]any{"jsonrpc": "2.0", "method": "notifications/initialized"}, caller) != nil {
		t.Fatal("a notification has no answer")
	}
	bad := s.Handle(ctx, generic(t, `{"jsonrpc": "2.0", "id": 7, "method": "tools/call", "params": {"name": "shop_Place", "arguments": {"sku": 1}}}`).(map[string]any), caller)["result"].(map[string]any)
	if bad["isError"] != true || bad["content"].([]any)[0].(map[string]any)["text"] != "invalid_input: input.euros: required; input.request_id: required; input.sku: must be string" {
		t.Fatal(bad)
	}
}

func freeTCPPort(t *testing.T) int {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port
}

func TestAnAgentOrdersOverMCPRecordedOnceRefusedOverTheLimitApprovedByAPerson(t *testing.T) {
	kernel := newTestKernel(t, []string{"shop.*", "mcp.*"}, kernelOptions{})
	kernel.start()
	c := kernel.client()
	shop := NewDomain("shop")
	order := NewAggregate(shop, "order", struct{}{})
	type placeData struct {
		SKU   string  `json:"sku"`
		Qty   int     `json:"qty"`
		Euros float64 `json:"euros"`
	}
	Handle(order, "Place", func(_ *CommandContext, _ struct{}, d placeData) ([]NewEvent, error) {
		if d.Euros > 5000 {
			return nil, Reject("limit_exceeded", "orders over €5,000 are not allowed")
		}
		return Events(Event("OrderPlaced", d)), nil
	})
	shop.Command("Place").Tool(ToolOptions{
		Description: "Orders material from the supplier. Up to €1,000 at once, up to €5,000 with a person's approval.",
		Input: generic(t, `{"type": "object", "properties": {"sku": {"type": "string"}, "qty": {"type": "integer", "minimum": 1},
			"euros": {"type": "number", "minimum": 0}}, "required": ["sku", "qty", "euros"], "additionalProperties": false}`).(map[string]any),
		// Held only where a person may say yes: above €5,000 the command refuses anyway.
		Approval: func(i map[string]any) string {
			if e := i["euros"].(float64); e > 1000 && e <= 5000 {
				return "orders over €1,000 need a person's approval"
			}
			return ""
		},
	})
	type row struct {
		ID         string `json:"id"`
		SKU        string `json:"sku"`
		By         string `json:"by"`
		Client     string `json:"client"`
		ApprovedBy string `json:"approved_by,omitempty"`
	}
	var mu sync.Mutex
	var orders []row
	view := shop.ReadModel("orders")
	On(view, "OrderPlaced", func(ctx *ListenerContext, d placeData) error {
		mu.Lock()
		defer mu.Unlock()
		orders = append(orders, row{ctx.Event.AggregateID, d.SKU, ctx.Event.Request.SenderIdentity, ctx.Event.Request.Attributes["mcp.client"],
			ctx.Event.Request.Attributes["mcp.approved_by"]})
		return nil
	})
	Answer(view, "ListOrders", func(_ *QueryContext, _ map[string]any) (map[string]any, error) {
		mu.Lock()
		defer mu.Unlock()
		return map[string]any{"orders": append([]row{}, orders...)}, nil
	})
	shop.Query("ListOrders").Tool(ToolOptions{Description: "The orders placed so far"})
	port := freeTCPPort(t)
	app, err := c.App(AppOptions{Service: "shop", Domains: []*Domain{shop}, MCP: &MCPOptions{
		Enabled: true, Port: port, Instructions: "Order only what the stock needs.",
		Authenticate: func(r *http.Request) (*RequestContext, error) {
			if r.Header.Get("authorization") == "Bearer alice" {
				return &RequestContext{SenderIdentity: "alice"}, nil
			}
			return nil, nil
		},
	}})
	if err != nil {
		t.Fatal(err)
	}
	running(t, func(ctx context.Context) error { return app.Run(ctx) })
	select {
	case <-app.Ready():
	case <-time.After(10 * time.Second):
		t.Fatal("not ready")
	}
	url := fmt.Sprintf("http://127.0.0.1:%d/mcp", port)
	if app.MCP().Where() != url {
		t.Fatal(app.MCP().Where())
	}
	post := func(body string, headers map[string]string) (int, http.Header, map[string]any) {
		req, _ := http.NewRequest("POST", url, strings.NewReader(body))
		req.Header.Set("content-type", "application/json")
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		var out map[string]any
		_ = json.NewDecoder(res.Body).Decode(&out)
		return res.StatusCode, res.Header, out
	}
	auth := map[string]string{"authorization": "Bearer alice"}
	with := func(more map[string]string) map[string]string {
		h := map[string]string{"authorization": "Bearer alice"}
		for k, v := range more {
			h[k] = v
		}
		return h
	}
	// Signed in or refused; a browser only from an allowed origin; only POST.
	if s, _, _ := post(`{"jsonrpc":"2.0","id":0,"method":"ping"}`, nil); s != 401 {
		t.Fatal(s)
	}
	if s, _, _ := post(`{"jsonrpc":"2.0","id":0,"method":"ping"}`, with(map[string]string{"origin": "https://evil.example"})); s != 403 {
		t.Fatal(s)
	}
	if res, err := http.Get(url); err != nil || res.StatusCode != 405 {
		t.Fatal(err, res)
	}
	if s, _, _ := post(`{"jsonrpc":"2.0","id":0,"method":"ping"}`, with(map[string]string{"mcp-protocol-version": "1999-01-01"})); s != 400 {
		t.Fatal(s)
	}
	s, h, init := post(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"claude-desktop","version":"1.0"}}}`, auth)
	if s != 200 || init["result"].(map[string]any)["instructions"] != "Order only what the stock needs." {
		t.Fatal(s, init)
	}
	session := h.Get("mcp-session-id")
	if session == "" {
		t.Fatal("no session")
	}
	if s, _, _ := post(`{"jsonrpc":"2.0","method":"notifications/initialized"}`, with(map[string]string{"mcp-session-id": session})); s != 202 {
		t.Fatal(s)
	}
	id := 1
	call := func(name string, args string) map[string]any {
		id++
		_, _, body := post(fmt.Sprintf(`{"jsonrpc":"2.0","id":%d,"method":"tools/call","params":{"name":%q,"arguments":%s}}`, id, name, args),
			with(map[string]string{"mcp-session-id": session, "mcp-protocol-version": "2025-06-18"}))
		return body["result"].(map[string]any)
	}
	structured := func(r map[string]any) map[string]any { return r["structuredContent"].(map[string]any) }
	text := func(r map[string]any) string { return r["content"].([]any)[0].(map[string]any)["text"].(string) }
	_, _, list := post(`{"jsonrpc":"2.0","id":1,"method":"tools/list"}`, with(map[string]string{"mcp-session-id": session}))
	var names []string
	for _, tool := range list["result"].(map[string]any)["tools"].([]any) {
		names = append(names, tool.(map[string]any)["name"].(string))
	}
	if !reflect.DeepEqual(names, []string{"shop_Place", "shop_ListOrders", "kernable_GetEvents", "kernable_FindEvents", "kernable_GetCase", "kernable_ListCases", "mcp_approval"}) {
		t.Fatal(names)
	}

	// Within the limit: placed at once; the person and the client recorded; a retry is the same order.
	placed := call("shop_Place", `{"sku":"steel-4mm","qty":20,"euros":750,"request_id":"r1"}`)
	if placed["isError"] != nil || structured(placed)["committed"] != true {
		t.Fatal(placed)
	}
	if again := call("shop_Place", `{"sku":"steel-4mm","qty":20,"euros":750,"request_id":"r1"}`); !reflect.DeepEqual(structured(again), structured(placed)) {
		t.Fatal("retried: not the same order", again)
	}
	listed := structured(call("shop_ListOrders", `{}`))["orders"].([]any)
	if len(listed) != 1 || listed[0].(map[string]any)["by"] != "alice" || listed[0].(map[string]any)["client"] != "claude-desktop 1.0" {
		t.Fatal(listed)
	}
	// Wrong input and the hard limit: clear refusals.
	if r := call("shop_Place", `{"sku":"x","qty":0,"euros":10,"request_id":"r2"}`); r["isError"] != true || text(r) != "invalid_input: input.qty: at least 1" {
		t.Fatal(r)
	}
	if r := call("shop_Place", `{"sku":"crane","qty":1,"euros":6000,"request_id":"r3"}`); r["isError"] != true || text(r) != "limit_exceeded: orders over €5,000 are not allowed" {
		t.Fatal(r)
	}
	// Above €1,000: held for a person.
	held := call("shop_Place", `{"sku":"copper","qty":5,"euros":2500,"request_id":"r4"}`)
	approval := structured(held)["approval_id"].(string)
	if structured(held)["state"] != "pending" || !strings.Contains(text(held), "A person has to approve it") {
		t.Fatal(held)
	}
	if again := call("shop_Place", `{"sku":"copper","qty":5,"euros":2500,"request_id":"r4"}`); !reflect.DeepEqual(structured(again), structured(held)) {
		t.Fatal("retried: not the same approval", again)
	}
	if p := structured(call("mcp_approval", fmt.Sprintf(`{"approval_id":%q}`, approval))); p["state"] != "pending" || p["requested_by"] != "alice" {
		t.Fatal(p)
	}
	ctx := context.Background()
	// Another tenant sees none of them.
	if l, err := c.Query(ctx, Query{Domain: "mcp", Type: "ListApprovals", Data: map[string]any{}, Tenant: "other"}); err != nil || string(l) != "[]" {
		t.Fatal("another tenant's approvals:", string(l), err)
	}
	if g, err := c.Query(ctx, Query{Domain: "mcp", Type: "GetApproval", Data: map[string]any{"id": approval}, Tenant: "other"}); err != nil || string(g) != "null" {
		t.Fatal("another tenant's approval:", string(g), err)
	}
	if o, err := Approve(ctx, c, approval, ApprovalOptions{Note: "ok for the copper", Context: &RequestContext{SenderIdentity: "bob"}}); err != nil || !o.Committed {
		t.Fatal(o, err)
	}
	var status map[string]any
	for i := 0; i < 100; i++ {
		status = structured(call("mcp_approval", fmt.Sprintf(`{"approval_id":%q}`, approval)))
		if status["state"] == "carried_out" || status["state"] == "failed" {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if status["state"] != "carried_out" || status["decided_by"] != "bob" || status["note"] != "ok for the copper" {
		t.Fatal(status)
	}
	listedNow := structured(call("shop_ListOrders", `{}`))["orders"].([]any)
	if len(listedNow) != 2 {
		t.Fatal(listedNow)
	}
	// Placed as the person the agent worked for; the approver on record.
	if o := listedNow[1].(map[string]any); o["by"] != "alice" || o["approved_by"] != "bob" {
		t.Fatal(o)
	}
	if o, _ := Approve(ctx, c, approval, ApprovalOptions{Context: &RequestContext{SenderIdentity: "bob"}}); o.Committed {
		t.Fatal("decided already")
	}
	// Declined: never placed.
	other := structured(call("shop_Place", `{"sku":"gold","qty":1,"euros":4000,"request_id":"r5"}`))["approval_id"].(string)
	if o, err := Decline(ctx, c, other, ApprovalOptions{Note: "too dear", Context: &RequestContext{SenderIdentity: "bob"}}); err != nil || !o.Committed {
		t.Fatal(o, err)
	}
	if s := structured(call("mcp_approval", fmt.Sprintf(`{"approval_id":%q}`, other)))["state"]; s != "declined" {
		t.Fatal(s)
	}
	if n := len(structured(call("shop_ListOrders", `{}`))["orders"].([]any)); n != 2 {
		t.Fatal(n)
	}
	if r := call("mcp_approval", `{"approval_id":"a-none"}`); r["isError"] != true {
		t.Fatal(r)
	}
}

func TestOverStdioTheAgentStartsTheAppTalksJSONLinesAndTheAppEndsWithItsInput(t *testing.T) {
	kernel := newTestKernel(t, []string{"notes.*"}, kernelOptions{})
	kernel.start()
	bin := filepath.Join(t.TempDir(), "mcpstdio")
	if runtime.GOOS == "windows" {
		bin += ".exe"
	}
	if out, err := exec.Command("go", "build", "-o", bin, "./testdata/mcpstdio").CombinedOutput(); err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	cmd := exec.Command(bin)
	cmd.Env = append(os.Environ(), "KERNABLE_MCP=stdio", "KERNABLE_URL="+kernel.url, "KERNABLE_KEY="+kernel.appKey, "KERNABLE_LOG=warn")
	stdin, _ := cmd.StdinPipe()
	stdout, _ := cmd.StdoutPipe()
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	lines := bufio.NewScanner(stdout)
	ask := func(message string) map[string]any {
		fmt.Fprintln(stdin, message)
		if !lines.Scan() {
			t.Fatalf("no answer to %s: %s", message, stderr.String())
		}
		var reply map[string]any // anything but JSON on stdout would break the agent
		if err := json.Unmarshal(lines.Bytes(), &reply); err != nil {
			t.Fatalf("not JSON on stdout: %q", lines.Text())
		}
		return reply
	}
	init := ask(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25","clientInfo":{"name":"cli"}}}`)
	if init["result"].(map[string]any)["serverInfo"].(map[string]any)["name"] != "notes" {
		t.Fatal(init)
	}
	fmt.Fprintln(stdin, `{"jsonrpc":"2.0","method":"notifications/initialized"}`)
	first := ask(`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"notes_Write","arguments":{"text":"call the supplier"}}}`)
	result := first["result"].(map[string]any)["structuredContent"].(map[string]any)
	if result["committed"] != true {
		t.Fatal(first)
	}
	second := ask(`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"notes_Write","arguments":{"text":"call the supplier"}}}`)
	if !reflect.DeepEqual(second["result"].(map[string]any)["structuredContent"], result) {
		t.Fatal("once: args: the same note", second)
	}
	aggregate := result["events"].([]any)[0].(map[string]any)["aggregateId"].(string)
	if !regexp.MustCompile(`^note-[0-9a-f]{16}$`).MatchString(aggregate) {
		t.Fatal(aggregate)
	}
	stdin.Close()
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	select {
	case err := <-done:
		var exit *exec.ExitError
		if errors.As(err, &exit) || err != nil {
			t.Fatalf("the app ends once the agent's input ends: %v: %s", err, stderr.String())
		}
	case <-time.After(20 * time.Second):
		cmd.Process.Kill()
		t.Fatal("the app did not end with its input")
	}
}

func TestTheKernelsEventsAndProcessCasesAsToolsVaultFieldsLeftOut(t *testing.T) {
	kernel := newTestKernel(t, []string{"shop.*", "mcp.*"}, kernelOptions{processes: true})
	kernel.start()
	c := kernel.client()
	shop := NewDomain("shop")
	shop.Event("CustomerRegistered", 1).Personal([]string{"email"}, func(_ map[string]any, id string) string { return id })
	Handle(NewAggregate(shop, "customer", struct{}{}), "Register", func(_ *CommandContext, _ struct{}, d map[string]any) ([]NewEvent, error) {
		return Events(Event("CustomerRegistered", d)), nil
	})
	order := NewAggregate(shop, "order", struct{}{})
	Handle(order, "Place", func(_ *CommandContext, _ struct{}, d map[string]any) ([]NewEvent, error) {
		return Events(Event("OrderPlaced", d)), nil
	})
	Handle(order, "Confirm", func(_ *CommandContext, _ struct{}, _ map[string]any) ([]NewEvent, error) {
		return Events(Event("OrderConfirmed", nil)), nil
	})
	shop.Process("fulfilment").
		Start("OrderPlaced", StartOptions{Key: "aggregateId", Data: Mapping{"orderId": "aggregateId"}}).
		Command("confirm", "order.Confirm", CommandStep{Aggregate: "case.orderId"}).
		End("done")
	port := freeTCPPort(t)
	app, err := c.App(AppOptions{Service: "shop", Domains: []*Domain{shop}, MCP: &MCPOptions{Enabled: true, Port: port, Context: &RequestContext{SenderIdentity: "ann"}}})
	if err != nil {
		t.Fatal(err)
	}
	running(t, func(ctx context.Context) error { return app.Run(ctx) })
	select {
	case <-app.Ready():
	case <-time.After(10 * time.Second):
		t.Fatal("not ready")
	}
	url := fmt.Sprintf("http://127.0.0.1:%d/mcp", port)
	call := func(name, args string) map[string]any {
		res, err := http.Post(url, "application/json", strings.NewReader(fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":%q,"arguments":%s}}`, name, args)))
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		var out map[string]any
		_ = json.NewDecoder(res.Body).Decode(&out)
		return out["result"].(map[string]any)
	}
	ctx := context.Background()
	ann := &RequestContext{SenderIdentity: "ann"}
	if _, err := c.Submit(ctx, Command{Domain: "shop", AggregateType: "customer", AggregateID: "c1", Type: "Register", Data: map[string]any{"email": "ann@example.com"}, Context: ann}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Submit(ctx, Command{Domain: "shop", AggregateType: "order", AggregateID: "o1", Type: "Place", Data: map[string]any{"customerId": "c1"}, Context: ann}); err != nil {
		t.Fatal(err)
	}
	var history []any
	for i := 0; i < 100 && len(history) < 2; i++ {
		history = call("kernable_GetEvents", `{"aggregateType":"shop.order","aggregateId":"o1"}`)["structuredContent"].(map[string]any)["events"].([]any)
		if len(history) < 2 {
			time.Sleep(50 * time.Millisecond)
		}
	}
	if len(history) != 2 || history[0].(map[string]any)["type"] != "shop.OrderPlaced" || history[1].(map[string]any)["type"] != "shop.OrderConfirmed" || history[0].(map[string]any)["by"] != "ann" {
		t.Fatal(history)
	}
	found := call("kernable_FindEvents", `{"type":"shop.CustomerRegistered"}`)["structuredContent"].(map[string]any)["events"].([]any)
	if len(found) != 1 || !reflect.DeepEqual(found[0].(map[string]any)["data"], map[string]any{"email": nil}) || !reflect.DeepEqual(found[0].(map[string]any)["redacted"], []any{"email"}) {
		t.Fatal("personal data never reaches the model", found)
	}
	if n := len(call("kernable_FindEvents", `{"type":"shop.*","limit":1}`)["structuredContent"].(map[string]any)["events"].([]any)); n != 1 {
		t.Fatal(n)
	}
	var cases []any
	for i := 0; i < 100; i++ {
		cases = call("kernable_ListCases", `{"process":"shop.fulfilment","key":"o1"}`)["structuredContent"].(map[string]any)["cases"].([]any)
		if len(cases) > 0 && cases[0].(map[string]any)["state"] == "ended" {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if len(cases) == 0 || cases[0].(map[string]any)["state"] != "ended" {
		t.Fatal(cases)
	}
	caseID := cases[0].(map[string]any)["caseId"].(string)
	got := call("kernable_GetCase", fmt.Sprintf(`{"process":"shop.fulfilment","caseId":%q}`, caseID))["structuredContent"].(map[string]any)
	steps := got["steps"].([]any)
	if got["key"] != "o1" || got["end"] != "done" || len(steps) != 1 || steps[0].(map[string]any)["step"] != "confirm" || steps[0].(map[string]any)["outcome"] != "committed" {
		t.Fatal(got)
	}
	if call("kernable_GetCase", `{"process":"shop.fulfilment","caseId":"nope"}`)["isError"] != true {
		t.Fatal("no such case")
	}
}

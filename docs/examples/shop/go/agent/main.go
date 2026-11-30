// Part 11: the shop's orders as tools for AI agents (MCP). It only offers them: the worker runs
// the commands, the read models answer the query.
package main

import (
	"context"
	"log"
	"net/http"
	"strings"

	kernable "github.com/kernable/kernable/sdks/go"
)

func main() {
	// #region tools
	// The same domain by name, with what an agent may call and how it is described to the model.
	shop := kernable.NewDomain("shop")
	orderID := map[string]any{"type": "string", "description": "The order's ID (the aggregateId Place answered)"}
	shop.Command("Place").Tool(kernable.ToolOptions{
		Description: "Opens a new, empty order for the customer. Its ID is the aggregateId in the answer.",
		Aggregate:   "order",
		Input: map[string]any{"type": "object", "properties": map[string]any{"customerId": map[string]any{"type": "string"}},
			"required": []any{"customerId"}, "additionalProperties": false},
	})
	shop.Command("AddItem").Tool(kernable.ToolOptions{
		Description:      "Adds an item to a draft order. More than 10 of one item need the customer's approval.",
		Aggregate:        "order",
		AggregateIDField: "orderId",
		Input: map[string]any{"type": "object", "properties": map[string]any{
			"orderId": orderID, "sku": map[string]any{"type": "string"}, "qty": map[string]any{"type": "integer", "minimum": 1},
		}, "required": []any{"orderId", "sku", "qty"}, "additionalProperties": false},
		Approval: func(i map[string]any) string {
			if i["qty"].(float64) > 10 {
				return "more than 10 of one item need the customer's approval"
			}
			return ""
		},
	})
	shop.Command("Submit").Tool(kernable.ToolOptions{
		Description:      "Submits a draft order with at least one item.",
		Aggregate:        "order",
		AggregateIDField: "orderId",
		Input: map[string]any{"type": "object", "properties": map[string]any{"orderId": orderID},
			"required": []any{"orderId"}, "additionalProperties": false},
	})
	shop.Query("GetOrder").Tool(kernable.ToolOptions{
		Description: "An order: its customer, status and items.",
		Input: map[string]any{"type": "object", "properties": map[string]any{"id": orderID},
			"required": []any{"id"}, "additionalProperties": false},
	})
	// #endregion tools

	// #region serve
	// The person the agent works for, from its request: here a bearer token that is the customer's
	// ID. Use your real sign-in instead.
	client, err := kernable.New(kernable.Options{})
	if err != nil {
		log.Fatal(err)
	}
	app, err := client.App(kernable.AppOptions{Service: "shop-agent", Domains: []*kernable.Domain{shop}, MCP: &kernable.MCPOptions{
		Enabled: true,
		Authenticate: func(r *http.Request) (*kernable.RequestContext, error) {
			customer := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
			if customer == "" {
				return nil, nil
			}
			return &kernable.RequestContext{SenderIdentity: customer}, nil
		},
	}})
	if err != nil {
		log.Fatal(err)
	}
	log.Fatal(app.Run(context.Background()))
	// #endregion serve
}

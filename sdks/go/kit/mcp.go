package kit

// The kit's MCP tools (mcp_tools.json, a copy of kits/fixtures/mcp-tools.json): what an AI agent
// may call for a person: the reads as soon as the app switches MCP on, the writes that change who
// may do what once allowed (MCPOptions{Allow: []string{"kit.groups"}}). Sign-in, passwords, keys
// and the like are never tools.

import (
	_ "embed"
	"encoding/json"
	"fmt"
	"strings"

	kernable "github.com/kernable/kernable/sdks/go"
)

//go:embed mcp_tools.json
var kitToolsFile []byte

// KitTool is one tool as mcp_tools.json describes it.
type KitTool struct {
	Type             string         `json:"type"`
	Kind             string         `json:"kind"`
	Area             string         `json:"area"`
	Description      string         `json:"description"`
	Input            map[string]any `json:"input"`
	AggregateIDField string         `json:"aggregateIdField"`
	Destructive      bool           `json:"destructive"`
}

// KitTools is the kit's tools, as the file lists them.
func KitTools() []KitTool {
	var file struct {
		Tools []KitTool `json:"tools"`
	}
	if err := json.Unmarshal(kitToolsFile, &file); err != nil {
		panic(fmt.Sprintf("kit: mcp_tools.json: %v", err))
	}
	return file.Tools
}

// DeclareKitTools declares the kit's tools on its domains (the writes only offered once allowed).
func DeclareKitTools(domains []*kernable.Domain) {
	for _, t := range KitTools() {
		name, typ, _ := strings.Cut(t.Type, ".")
		var domain *kernable.Domain
		for _, d := range domains {
			if d.Name == name {
				domain = d
			}
		}
		if domain == nil {
			panic(fmt.Sprintf("kit: the tool %s: no domain %s", t.Type, name))
		}
		o := kernable.ToolOptions{Description: t.Description, Area: t.Area, Input: t.Input, AggregateIDField: t.AggregateIDField, Destructive: t.Destructive}
		if t.Kind == "query" {
			domain.Query(typ).Tool(o)
		} else {
			domain.Command(typ).Tool(o)
		}
	}
}

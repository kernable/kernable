// The app an agent starts for MCP over stdio (mcp_test.go): KERNABLE_MCP=stdio switches it on.
package main

import (
	"context"
	"fmt"
	"os"

	kernable "github.com/kernable/kernable/sdks/go"
)

func main() {
	notes := kernable.NewDomain("notes")
	note := kernable.NewAggregate(notes, "note", struct{}{})
	kernable.Handle(note, "Write", func(_ *kernable.CommandContext, _ struct{}, d map[string]any) ([]kernable.NewEvent, error) {
		return kernable.Events(kernable.Event("Written", d)), nil
	})
	notes.Command("Write").Tool(kernable.ToolOptions{
		Description: "Writes a note",
		Input:       map[string]any{"type": "object", "properties": map[string]any{"text": map[string]any{"type": "string"}}, "required": []any{"text"}},
		Once:        kernable.OnceArgs,
	})
	c, err := kernable.New(kernable.Options{})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	defer c.Close()
	app, err := c.App(kernable.AppOptions{Service: "notes", Domains: []*kernable.Domain{notes},
		MCP: &kernable.MCPOptions{Context: &kernable.RequestContext{SenderIdentity: "carol"}}})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	if err := app.Run(context.Background()); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

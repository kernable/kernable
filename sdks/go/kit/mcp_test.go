package kit

// The kit's MCP tools: the copy beside the code is the shared file, every tool is declared on its
// domain with an area (off until an app names it), and no tool is a sign-in, a secret or a key.

import (
	"bytes"
	"os"
	"slices"
	"strings"
	"testing"

	kernable "github.com/kernable/kernable/sdks/go"
)

func TestTheKitsCopyOfMCPToolsJSONIsTheSharedFixture(t *testing.T) {
	shared, err := os.ReadFile("../../../kits/fixtures/mcp-tools.json")
	if err != nil {
		t.Skip("not in the kernable repository")
	}
	if !bytes.Equal(kitToolsFile, shared) {
		t.Fatal("kit/mcp_tools.json differs from kits/fixtures/mcp-tools.json: cp ../../../kits/fixtures/mcp-tools.json mcp_tools.json")
	}
}

func TestTheKitOffersItsReadsWithMCPOnItsWritesOnceAllowedExactlyTheFiles(t *testing.T) {
	domains := KitDomains()
	file := KitTools()
	reads, writes := 0, 0
	for _, k := range file {
		if k.Area == "" {
			reads++
		} else {
			writes++
		}
		if k.Kind == "command" && k.Area == "" {
			t.Fatalf("%s: every write needs allowing", k.Type)
		}
	}
	if tools, err := kernable.ToolsOf(domains, ""); err != nil || len(tools) != reads {
		t.Fatal(len(tools), err)
	}
	tools, err := kernable.ToolsOf(domains, "", "kit")
	if err != nil {
		t.Fatal(err)
	}
	var offered, declared []string
	for _, tool := range tools {
		offered = append(offered, tool.Domain+"."+tool.Type)
	}
	for _, d := range file {
		declared = append(declared, d.Type)
	}
	slices.Sort(offered)
	slices.Sort(declared)
	if !slices.Equal(offered, declared) {
		t.Fatalf("offered %v, declared %v", offered, declared)
	}
	for _, tool := range tools {
		i := slices.IndexFunc(file, func(d KitTool) bool { return d.Type == tool.Domain+"."+tool.Type })
		if file[i].Kind != tool.Kind || file[i].Description != tool.Description {
			t.Fatalf("%s: %+v", tool.Name, tool)
		}
	}
	groups, _ := kernable.ToolsOf(domains, "", "kit.groups")
	var names []string
	for _, tool := range groups {
		if tool.Options.Area != "" {
			names = append(names, tool.Name)
		}
	}
	slices.Sort(names)
	if !slices.Equal(names, []string{"group_CreateGroup", "group_SetPermissions", "group_UpdateGroup"}) {
		t.Fatal(names)
	}
}

func TestNoSignInSecretKeyOrOwnerIsEverATool(t *testing.T) {
	never := []string{"SignIn", "Session", "Password", "Passkey", "Totp", "SecondFactor", "RecoveryCodes", "ApiKey", "Sso", "Account", "Owner",
		"DeleteTenant", "SuspendTenant", "Token", "Accept", "Join"}
	for _, tool := range KitTools() {
		for _, n := range never {
			if strings.Contains(tool.Type, n) {
				t.Fatal(tool.Type)
			}
		}
	}
	if bytes.Contains(kitToolsFile, []byte(`"owner"`)) {
		t.Fatal("owners cannot be invited by an agent")
	}
}

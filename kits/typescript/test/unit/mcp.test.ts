// The kit's MCP tools: the copy beside the code is the shared file, every tool is declared on its
// domain with an area (off until an app names it), and no tool is a sign-in, a secret or a key.

import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";

import { toolsOf } from "@kernable/sdk";

import { kitDomains } from "../../src/kit.ts";
import { KIT_TOOLS } from "../../src/mcp.ts";

const AREAS = ["kit.directory", "kit.groups", "kit.invitations", "kit.memberships"];

test("the kit's copy of mcp-tools.json is the shared fixture", () => {
  const shared = new URL("../../../fixtures/mcp-tools.json", import.meta.url);
  assert.equal(readFileSync(new URL("../../src/mcp-tools.json", import.meta.url), "utf8"), readFileSync(shared, "utf8"));
});

test("the kit offers no tool until an app names its area, then exactly the file's", () => {
  const domains = kitDomains();
  assert.deepEqual(toolsOf(domains), []);
  const tools = toolsOf(domains, "mcp", AREAS);
  assert.deepEqual(tools.map((t) => `${t.domain}.${t.type}`).sort(), KIT_TOOLS.map((t) => t.type).sort());
  for (const t of tools) {
    const declared = KIT_TOOLS.find((k) => k.type === `${t.domain}.${t.type}`)!;
    assert.equal(t.kind, declared.kind, t.name);
    assert.equal(t.description, declared.description);
  }
  assert.deepEqual(toolsOf(domains, "mcp", ["kit.groups"]).map((t) => t.name).sort(), ["group_CreateGroup", "group_SetPermissions", "group_UpdateGroup"]);
});

test("no sign-in, secret, key or owner is ever a tool", () => {
  const never = /SignIn|Session|Password|Passkey|Totp|SecondFactor|RecoveryCodes|ApiKey|Sso|Account|Owner|DeleteTenant|SuspendTenant|Token|Accept|Join/;
  for (const t of KIT_TOOLS) assert.doesNotMatch(t.type, never);
  assert.ok(!JSON.stringify(KIT_TOOLS).includes('"owner"'), "owners cannot be invited by an agent");
});

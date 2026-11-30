"""MCP without a kernel: the settings and KERNABLE_MCP, the tools a domain declares, input checks,
command IDs for retried calls (the same as in the other SDKs), and the protocol's answers that need
no kernel.

Run from sdks/python: .venv/bin/python -m unittest tests.unit.test_mcp
"""

import unittest
from datetime import datetime, timezone

from kernable import Command, Mcp, McpServer, Query, RequestContext, check_schema, domain, mcp_settings, tools_of
from kernable.mcp import Caller, command_id_of


def shop():
    d = domain("shop")
    order = d.aggregate("order", {})
    order.command("Place", lambda s, data: [{"type": "Placed"}])
    order.command("Cancel", lambda s, data: [])
    d.command("Place").tool(
        "Places an order",
        input={"type": "object", "properties": {"sku": {"type": "string"}, "euros": {"type": "number", "minimum": 0}},
               "required": ["sku", "euros"]},
        approval=lambda i: i["euros"] > 1000 and "over €1,000",
    )
    d.command("Cancel").tool("Cancels an order", once="none", aggregate_id="id", destructive=True)
    d.read_model("orders").query("GetOrder", lambda data: None)
    d.query("GetOrder").tool("An order", input={"type": "object", "properties": {"id": {"type": "string"}}})
    return d


class McpTest(unittest.TestCase):
    def test_mcp_is_off_unless_the_app_or_kernable_mcp_switches_it_on(self):
        self.assertIsNone(mcp_settings(None, ""))
        self.assertIsNone(mcp_settings(Mcp(enabled=False), ""))
        on = mcp_settings(Mcp(enabled=True), "")
        self.assertEqual((on.transport, on.host, on.port, on.path), ("http", "127.0.0.1", 7700, "/mcp"))
        self.assertIsNone(mcp_settings(Mcp(enabled=True), "off"), "operations switch it off")
        self.assertEqual(mcp_settings(None, "stdio").transport, "stdio")
        self.assertEqual(mcp_settings(None, "http:7800").port, 7800)
        both = mcp_settings(None, "http:0.0.0.0:7801")
        self.assertEqual((both.host, both.port), ("0.0.0.0", 7801))
        self.assertEqual(mcp_settings(Mcp(port=9000), "on").port, 9000)
        with self.assertRaisesRegex(ValueError, "KERNABLE_MCP"):
            mcp_settings(None, "yes")
        with self.assertRaisesRegex(ValueError, "port"):
            mcp_settings(None, "http:99999")

    def test_only_declared_commands_and_queries_become_tools_with_request_id_for_once_field(self):
        tools = tools_of([shop()])
        self.assertEqual([(t.name, t.kind) for t in tools],
                         [("shop_Place", "command"), ("shop_Cancel", "command"), ("shop_GetOrder", "query"), ("mcp_approval", "approval")])
        place = tools[0]
        self.assertEqual(place.aggregate_type, "order")
        self.assertEqual(place.input_schema["required"], ["sku", "euros", "request_id"])
        self.assertIn("request_id", place.input_schema["properties"])
        self.assertTrue(tools[1].annotations["destructiveHint"])
        self.assertNotIn("required", tools[1].input_schema, "once: none adds nothing")
        self.assertTrue(tools[2].annotations["readOnlyHint"])

    def test_a_tool_of_an_area_is_offered_only_when_the_app_names_its_area(self):
        d = domain("crm")
        contact = d.aggregate("contact", {})
        contact.command("Add", lambda s, data: [])
        contact.command("Merge", lambda s, data: [])
        d.command("Add").tool("Adds a contact")
        d.command("Merge").tool("Merges two contacts", area="crm.admin")
        self.assertEqual([t.name for t in tools_of([d])], ["crm_Add"])
        self.assertEqual([t.name for t in tools_of([d], "mcp", ["crm.admin"])], ["crm_Add", "crm_Merge"])

    def test_a_tool_needs_a_description_one_aggregate_and_a_unique_valid_name(self):
        d = domain("shop")
        d.aggregate("a", {}).command("Do", lambda s, data: [])
        d.aggregate("b", {}).command("Do", lambda s, data: [])
        d.command("Do").tool("Does it")
        with self.assertRaisesRegex(ValueError, "several aggregates"):
            tools_of([d])
        d.command("Do").tool("Does it", aggregate="a")
        self.assertEqual(tools_of([d])[0].aggregate_type, "a", "declared again: the same declaration")
        d.command("Nothing").tool("No handler")
        with self.assertRaisesRegex(ValueError, "no aggregate"):
            tools_of([d])
        e = domain("x")
        e.aggregate("a", {}).command("Do", lambda s, data: [])
        e.command("Do").tool(" ")
        with self.assertRaisesRegex(ValueError, "description"):
            tools_of([e])
        e.command("Do").tool("ok", name="has space")
        with self.assertRaisesRegex(ValueError, "letters, digits"):
            tools_of([e])

    def test_command_and_query_classes_declare_their_tool_as_an_attribute(self):
        class Register(Command):
            tool = {"description": "Registers a supplier", "input": {"type": "object", "properties": {"name": {"type": "string"}}}}
            name: str

        class Suppliers(Query[list]):
            tool = {"description": "Lists the suppliers"}

        d = domain("buying")
        d.aggregate("supplier", {}).command(Register, lambda s, data: [])
        d.read_model("suppliers").query(Suppliers, lambda data: [])
        tools = tools_of([d])
        self.assertEqual([t.name for t in tools], ["buying_Register", "buying_Suppliers"])
        self.assertIs(tools[0].cls, Register)

    def test_input_is_checked_against_the_schemas_keywords(self):
        schema = {
            "type": "object",
            "properties": {
                "sku": {"type": "string", "minLength": 2, "pattern": "^[a-z-]+$"},
                "qty": {"type": "integer", "minimum": 1, "maximum": 10},
                "kind": {"enum": ["steel", "wood"]},
                "tags": {"type": "array", "items": {"type": "string"}, "maxItems": 2},
            },
            "required": ["sku", "qty"],
            "additionalProperties": False,
        }
        self.assertEqual(check_schema({"sku": "ab", "qty": 3, "kind": "wood", "tags": ["x"]}, schema), [])
        self.assertEqual(check_schema({"sku": "A", "qty": 1.5, "kind": "gold", "tags": [1, "a", "b"], "extra": True}, schema), [
            "input.sku: at least 2 characters",
            "input.sku: must match ^[a-z-]+$",
            "input.qty: must be integer",
            'input.kind: must be one of "steel", "wood"',
            "input.tags: at most 2 items",
            "input.tags[0]: must be string",
            "input.extra: not expected",
        ])
        self.assertEqual(check_schema({}, schema), ["input.sku: required", "input.qty: required"])
        self.assertEqual(check_schema([], schema), ["input: must be object"])
        self.assertEqual(check_schema(True, {"type": "integer"}), ["input: must be integer"], "a bool is no number")

    def test_a_retried_call_is_the_same_command_the_same_in_every_sdk(self):
        place, cancel = tools_of([shop()])[:2]
        # The same IDs as the TypeScript SDK computes (its tests hold them too).
        self.assertEqual(command_id_of(place, {"sku": "a", "request_id": "r1"}), "mcp-54407fa335688aaa4dadcd6f679e5902")
        place.once = "args"
        day = datetime(2026, 11, 30, 8, tzinfo=timezone.utc)
        args = {"sku": "ä", "qty": 2, "euros": 7.5, "tags": ["x", None], "nested": {"b": 1, "a": 2}, "request_id": "ignored"}
        self.assertEqual(command_id_of(place, args, day), "mcp-855c3801138b4bec94e33c54c906266c")
        self.assertNotEqual(command_id_of(place, args, datetime(2026, 12, 1, 8, tzinfo=timezone.utc)), command_id_of(place, args, day))
        self.assertNotEqual(command_id_of(cancel, {}), command_id_of(cancel, {}), "once: none")

    def test_the_protocol_initialize_ping_tools_list_unknown_methods_and_tools_notifications(self):
        server = McpServer(None, mcp_settings(Mcp(enabled=True, instructions="Buy carefully"), ""), tools_of([shop()]), "shop", "1.2.0")
        caller = Caller(context=RequestContext())
        init = server.handle({"jsonrpc": "2.0", "id": 1, "method": "initialize",
                              "params": {"protocolVersion": "2025-06-18", "clientInfo": {"name": "claude", "version": "1"}}}, caller)
        self.assertEqual(init["result"], {
            "protocolVersion": "2025-06-18",
            "capabilities": {"tools": {"listChanged": False}},
            "serverInfo": {"name": "shop", "version": "1.2.0"},
            "instructions": "Buy carefully",
        })
        self.assertEqual(caller.client, "claude 1")
        newer = server.handle({"jsonrpc": "2.0", "id": 2, "method": "initialize", "params": {"protocolVersion": "2099-01-01"}}, Caller(RequestContext()))
        self.assertEqual(newer["result"]["protocolVersion"], "2025-11-25", "an unknown version: our newest")
        self.assertEqual(server.handle({"jsonrpc": "2.0", "id": 3, "method": "ping"}, caller)["result"], {})
        self.assertEqual(len(server.handle({"jsonrpc": "2.0", "id": 4, "method": "tools/list"}, caller)["result"]["tools"]), 4)
        self.assertEqual(server.handle({"jsonrpc": "2.0", "id": 5, "method": "nope"}, caller)["error"]["code"], -32601)
        self.assertEqual(server.handle({"jsonrpc": "2.0", "id": 6, "method": "tools/call", "params": {"name": "nope"}}, caller)["error"]["code"], -32602)
        self.assertIsNone(server.handle({"jsonrpc": "2.0", "method": "notifications/initialized"}, caller))
        bad = server.handle({"jsonrpc": "2.0", "id": 7, "method": "tools/call", "params": {"name": "shop_Place", "arguments": {"sku": 1}}}, caller)["result"]
        self.assertTrue(bad["isError"])
        self.assertEqual(bad["content"][0]["text"], "invalid_input: input.euros: required; input.request_id: required; input.sku: must be string")


if __name__ == "__main__":
    unittest.main()

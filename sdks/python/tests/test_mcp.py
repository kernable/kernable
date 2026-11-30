"""MCP against a real kernel: an agent orders material over HTTP (recorded with the person and the
client, once on retries, refused over the hard limit, held for a person above the approval limit,
then carried out once), sign-in and origins enforced; and over stdio, the agent starting the app.

Run from sdks/python: .venv/bin/python -m unittest tests.test_mcp   (after `cargo build`)
"""

import json
import os
import socket
import subprocess
import sys
import threading
import time
import unittest
import urllib.error
import urllib.request
from unittest import mock

from kernable import Kernable, Mcp, Rejected, RequestContext, approve, decline, domain
from tests.kernel import TestKernel


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def buying():
    shop = domain("shop")
    orders: dict[str, dict] = {}

    def place(s, data):
        if s.get("placed"):
            raise Rejected("placed already", "placed")
        if data["euros"] > 5000:
            raise Rejected("orders over €5,000 are not allowed", "limit_exceeded")
        return [{"type": "OrderPlaced", "data": data}]

    shop.aggregate("order", {"placed": False}).command("Place", place)
    shop.command("Place").tool(
        "Orders material from the supplier. Up to €1,000 at once, up to €5,000 with a person's approval.",
        input={"type": "object",
               "properties": {"sku": {"type": "string"}, "qty": {"type": "integer", "minimum": 1}, "euros": {"type": "number", "minimum": 0}},
               "required": ["sku", "qty", "euros"], "additionalProperties": False},
        # Held only where a person may say yes: above €5,000 the command refuses anyway.
        approval=lambda i: 1000 < i["euros"] <= 5000 and "orders over €1,000 need a person's approval",
    )
    view = shop.read_model("orders")

    @view.on("OrderPlaced")
    def _(data, evt, ctx):
        orders[evt.aggregate_id] = {**data, "by": ctx.request.sender_identity, "client": ctx.request.attributes.get("mcp.client"),
                                    "approved_by": ctx.request.attributes.get("mcp.approved_by")}

    view.query("ListOrders", lambda data: {"orders": [{"id": id, **o} for id, o in orders.items()]})
    shop.query("ListOrders").tool("The orders placed so far")
    return shop


def rpc(url: str, body, headers: dict | None = None, method: str = "POST"):
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(url, data=data, method=method,
                                 headers={"content-type": "application/json", "accept": "application/json, text/event-stream", **(headers or {})})
    try:
        with urllib.request.urlopen(req, timeout=10) as res:
            text = res.read().decode()
            return res.status, res.headers, json.loads(text) if text else None
    except urllib.error.HTTPError as err:
        text = err.read().decode()
        return err.code, err.headers, json.loads(text) if text else None


class McpTest(unittest.TestCase):
    def setUp(self):
        env = mock.patch.dict(os.environ, {"KERNABLE_LOG": "warn"})
        env.start()
        self.addCleanup(env.stop)

    def test_an_agent_orders_over_mcp_recorded_once_refused_over_the_limit_approved_by_a_person(self):
        kernel = TestKernel(["shop.*", "mcp.*"])
        kernel.start()
        self.addCleanup(kernel.dispose)
        k = Kernable(kernel.url, kernel.app_key)
        self.addCleanup(k.close)
        port = free_port()

        def who(request):
            return RequestContext(sender_identity="alice") if request.headers.get("authorization") == "Bearer alice" else None

        app = k.app(service="shop", domains=[buying()],
                    mcp=Mcp(enabled=True, port=port, instructions="Order only what the stock needs.", authenticate=who))
        threading.Thread(target=app.run, daemon=True).start()
        self.addCleanup(app.stop)
        self.assertTrue(app.ready.wait(10))
        url = f"http://127.0.0.1:{port}/mcp"
        self.assertEqual(app.mcp.where, url)
        auth = {"authorization": "Bearer alice"}

        # Signed in or refused; a browser only from an allowed origin; only POST.
        self.assertEqual(rpc(url, {"jsonrpc": "2.0", "id": 0, "method": "ping"})[0], 401)
        self.assertEqual(rpc(url, {"jsonrpc": "2.0", "id": 0, "method": "ping"}, {**auth, "origin": "https://evil.example"})[0], 403)
        self.assertEqual(rpc(url, None, method="GET")[0], 405)
        self.assertEqual(rpc(url, {"jsonrpc": "2.0", "id": 0, "method": "ping"}, {**auth, "mcp-protocol-version": "1999-01-01"})[0], 400)

        status, headers, init = rpc(url, {"jsonrpc": "2.0", "id": 1, "method": "initialize",
                                          "params": {"protocolVersion": "2025-06-18", "capabilities": {},
                                                     "clientInfo": {"name": "claude-desktop", "version": "1.0"}}}, auth)
        self.assertEqual(status, 200)
        self.assertEqual(init["result"]["instructions"], "Order only what the stock needs.")
        session = headers["mcp-session-id"]
        self.assertTrue(session)
        self.assertEqual(rpc(url, {"jsonrpc": "2.0", "method": "notifications/initialized"}, {**auth, "mcp-session-id": session})[0], 202)
        ids = iter(range(2, 1000))

        def call(name, args):
            _, _, body = rpc(url, {"jsonrpc": "2.0", "id": next(ids), "method": "tools/call", "params": {"name": name, "arguments": args}},
                             {**auth, "mcp-session-id": session, "mcp-protocol-version": "2025-06-18"})
            return body["result"]

        tools = rpc(url, {"jsonrpc": "2.0", "id": 1, "method": "tools/list"}, {**auth, "mcp-session-id": session})[2]["result"]["tools"]
        self.assertEqual([t["name"] for t in tools], ["shop_Place", "shop_ListOrders", "kernable_GetEvents", "kernable_FindEvents",
                                                      "kernable_GetCase", "kernable_ListCases", "mcp_approval"])

        # Within the limit: placed at once, with its events; the person and the client recorded.
        placed = call("shop_Place", {"sku": "steel-4mm", "qty": 20, "euros": 750, "request_id": "r1"})
        self.assertNotIn("isError", placed, placed)
        self.assertTrue(placed["structuredContent"]["committed"])
        self.assertEqual(placed["structuredContent"]["events"][0]["data"], {"sku": "steel-4mm", "qty": 20, "euros": 750})
        # Retried with the same request_id: the same order, not a second one.
        self.assertEqual(call("shop_Place", {"sku": "steel-4mm", "qty": 20, "euros": 750, "request_id": "r1"})["structuredContent"],
                         placed["structuredContent"])
        listed = call("shop_ListOrders", {})["structuredContent"]["orders"]
        self.assertEqual(len(listed), 1)
        self.assertEqual((listed[0]["by"], listed[0]["client"]), ("alice", "claude-desktop 1.0"))

        # Wrong input and the hard limit: clear refusals the model can act on.
        wrong = call("shop_Place", {"sku": "x", "qty": 0, "euros": 10, "request_id": "r2"})
        self.assertEqual((wrong["isError"], wrong["content"][0]["text"]), (True, "invalid_input: input.qty: at least 1"))
        over = call("shop_Place", {"sku": "crane", "qty": 1, "euros": 6000, "request_id": "r3"})
        self.assertEqual((over["isError"], over["content"][0]["text"]), (True, "limit_exceeded: orders over €5,000 are not allowed"))

        # Above €1,000: held for a person; the model gets an ID and asks how it stands.
        held = call("shop_Place", {"sku": "copper", "qty": 5, "euros": 2500, "request_id": "r4"})
        self.assertEqual(held["structuredContent"]["state"], "pending")
        id = held["structuredContent"]["approval_id"]
        self.assertIn("A person has to approve it", held["content"][0]["text"])
        self.assertEqual(call("shop_Place", {"sku": "copper", "qty": 5, "euros": 2500, "request_id": "r4"})["structuredContent"],
                         held["structuredContent"], "retried: the same approval")
        pending = call("mcp_approval", {"approval_id": id})["structuredContent"]
        self.assertEqual((pending["state"], pending["requested_by"]), ("pending", "alice"))
        self.assertEqual(len(k.query("mcp", "ListApprovals", {"state": "pending"})), 1)
        # Another tenant sees none of them.
        self.assertEqual(k.query("mcp", "ListApprovals", {}, tenant="other"), [])
        self.assertIsNone(k.query("mcp", "GetApproval", {"id": id}, tenant="other"))

        # A person approves: placed once, and the approval says how it went.
        self.assertTrue(approve(k, id, note="ok for the copper", context=RequestContext(sender_identity="bob")).committed)
        status_ = None
        for _ in range(100):
            status_ = call("mcp_approval", {"approval_id": id})["structuredContent"]
            if status_["state"] in ("carried_out", "failed"):
                break
            time.sleep(0.05)
        self.assertEqual((status_["state"], status_["decided_by"], status_["note"]), ("carried_out", "bob", "ok for the copper"), status_)
        orders = call("shop_ListOrders", {})["structuredContent"]["orders"]
        self.assertEqual([o["sku"] for o in orders], ["steel-4mm", "copper"])
        # Placed as the person the agent worked for; the approver on record.
        self.assertEqual((orders[1]["by"], orders[1]["approved_by"]), ("alice", "bob"))
        self.assertFalse(approve(k, id, context=RequestContext(sender_identity="bob")).committed, "decided already")

        # Declined: never placed.
        other = call("shop_Place", {"sku": "gold", "qty": 1, "euros": 4000, "request_id": "r5"})["structuredContent"]["approval_id"]
        self.assertTrue(decline(k, other, note="too dear", context=RequestContext(sender_identity="bob")).committed)
        self.assertEqual(call("mcp_approval", {"approval_id": other})["structuredContent"]["state"], "declined")
        self.assertEqual(len(call("shop_ListOrders", {})["structuredContent"]["orders"]), 2)
        self.assertTrue(call("mcp_approval", {"approval_id": "a-none"})["isError"])

    def test_the_kernels_events_and_process_cases_as_tools_vault_fields_left_out(self):
        kernel = TestKernel(["shop.*", "mcp.*"], grants=["process=shop.*"])
        kernel.start()
        self.addCleanup(kernel.dispose)
        k = Kernable(kernel.url, kernel.app_key)
        self.addCleanup(k.close)
        shop = domain("shop")
        shop.event("CustomerRegistered", 1).personal(["email"], lambda d, id: id)
        shop.aggregate("customer", {}).command("Register", lambda s, data: [{"type": "CustomerRegistered", "data": data}])
        order = shop.aggregate("order", {})
        order.command("Place", lambda s, data: [{"type": "OrderPlaced", "data": data}])
        order.command("Confirm", lambda s, data: [{"type": "OrderConfirmed"}])
        (shop.process("fulfilment")
         .start("shop.OrderPlaced", key="aggregate_id", data={"order_id": "aggregate_id"})
         .command("confirm", "shop.order.Confirm", aggregate="case.order_id")
         .end("done"))
        port = free_port()
        app = k.app(service="shop", domains=[shop], mcp=Mcp(enabled=True, port=port, context=RequestContext(sender_identity="ann")))
        threading.Thread(target=app.run, daemon=True).start()
        self.addCleanup(app.stop)
        self.assertTrue(app.ready.wait(10))
        url = f"http://127.0.0.1:{port}/mcp"

        def call(name, args):
            return rpc(url, {"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": name, "arguments": args}})[2]["result"]

        ann = RequestContext(sender_identity="ann")
        k.submit("shop", "customer", "c1", "Register", {"email": "ann@example.com"}, context=ann)
        k.submit("shop", "order", "o1", "Place", {"customerId": "c1"}, context=ann)
        history = {"events": []}
        for _ in range(100):
            history = call("kernable_GetEvents", {"aggregateType": "shop.order", "aggregateId": "o1"})["structuredContent"]
            if len(history["events"]) >= 2:
                break
            time.sleep(0.05)
        self.assertEqual([e["type"] for e in history["events"]], ["shop.OrderPlaced", "shop.OrderConfirmed"])
        self.assertEqual(history["events"][0]["by"], "ann")
        found = call("kernable_FindEvents", {"type": "shop.CustomerRegistered"})["structuredContent"]["events"]
        self.assertEqual((found[0]["data"], found[0]["redacted"]), ({"email": None}, ["email"]), "personal data never reaches the model")
        self.assertEqual(len(call("kernable_FindEvents", {"type": "shop.*", "limit": 1})["structuredContent"]["events"]), 1)
        cases = []
        for _ in range(100):
            cases = call("kernable_ListCases", {"process": "shop.fulfilment", "key": "o1"})["structuredContent"]["cases"]
            if cases and cases[0]["state"] == "ended":
                break
            time.sleep(0.05)
        self.assertEqual(cases[0]["state"], "ended", cases)
        c = call("kernable_GetCase", {"process": "shop.fulfilment", "caseId": cases[0]["caseId"]})["structuredContent"]
        self.assertEqual((c["key"], c["end"], [f"{s['step']}:{s['outcome']}" for s in c["steps"]]), ("o1", "done", ["confirm:committed"]))
        self.assertTrue(call("kernable_GetCase", {"process": "shop.fulfilment", "caseId": "nope"})["isError"])

    def test_over_stdio_the_agent_starts_the_app_talks_json_lines_and_the_app_ends_with_its_input(self):
        kernel = TestKernel(["notes.*"])
        kernel.start()
        self.addCleanup(kernel.dispose)
        here = os.path.dirname(os.path.abspath(__file__))
        child = subprocess.Popen([sys.executable, os.path.join(here, "mcp_stdio_app.py")],
                                 env={**os.environ, "KERNABLE_MCP": "stdio", "KERNABLE_URL": kernel.url, "KERNABLE_KEY": kernel.app_key,
                                      "PYTHONPATH": os.path.dirname(here)},
                                 stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)

        def ask(message):
            child.stdin.write(json.dumps(message) + "\n")
            child.stdin.flush()
            return json.loads(child.stdout.readline())  # anything but JSON on stdout would break the agent

        try:
            init = ask({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2025-11-25", "clientInfo": {"name": "cli"}}})
            self.assertEqual(init["result"]["serverInfo"]["name"], "notes")
            child.stdin.write(json.dumps({"jsonrpc": "2.0", "method": "notifications/initialized"}) + "\n")
            first = ask({"jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": {"name": "notes_Write", "arguments": {"text": "call the supplier"}}})
            self.assertTrue(first["result"]["structuredContent"]["committed"], first)
            second = ask({"jsonrpc": "2.0", "id": 3, "method": "tools/call", "params": {"name": "notes_Write", "arguments": {"text": "call the supplier"}}})
            self.assertEqual(second["result"]["structuredContent"], first["result"]["structuredContent"], "once: args: the same note")
            self.assertRegex(first["result"]["structuredContent"]["events"][0]["aggregateId"], r"^note-[0-9a-f]{16}$")
        finally:
            child.stdin.close()
            self.assertEqual(child.wait(20), 0, "the app ends once the agent's input ends")
            child.stdout.close()


if __name__ == "__main__":
    unittest.main()

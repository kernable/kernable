"""The kit's MCP tools (`mcp_tools.json`, a copy of kits/fixtures/mcp-tools.json): what an AI agent
may call for a person: the reads as soon as the app switches MCP on, the writes that change who may
do what once allowed (`Mcp(allow=["kit.groups"])`). Sign-in, passwords, keys and the like are never
tools."""

import json
from pathlib import Path

from kernable import Domain

#: The kit's tools, as the file lists them.
KIT_TOOLS: list[dict] = json.loads((Path(__file__).parent / "mcp_tools.json").read_text())["tools"]


def declare_kit_tools(domains: list[Domain]) -> None:
    """Declares the kit's tools on its domains (the writes only offered once allowed)."""
    by_name = {d.name: d for d in domains}
    for t in KIT_TOOLS:
        name, type = t["type"].split(".")
        options = {"area": t.get("area"), "input": t.get("input"), "destructive": t.get("destructive", False)}
        if t.get("aggregateIdField"):
            options["aggregate_id"] = t["aggregateIdField"]
        spec = by_name[name].query(type) if t["kind"] == "query" else by_name[name].command(type)
        spec.tool(t["description"], **options)

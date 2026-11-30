"""The app an agent starts for MCP over stdio (tests/test_mcp.py): KERNABLE_MCP=stdio switches it on."""

from kernable import Kernable, Mcp, RequestContext, domain

notes = domain("notes")
notes.aggregate("note", {}).command("Write", lambda s, data: [{"type": "Written", "data": data}])
notes.command("Write").tool("Writes a note", input={"type": "object", "properties": {"text": {"type": "string"}}, "required": ["text"]},
                            once="args")
k = Kernable()
k.app(service="notes", domains=[notes], mcp=Mcp(context=RequestContext(sender_identity="carol"))).run()
k.close()

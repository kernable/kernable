// The app an agent starts for MCP over stdio (test/mcp.test.ts): KERNABLE_MCP=stdio switches it on.

import { Kernable, domain } from "../src/index.ts";

const notes = domain("notes");
notes.aggregate("note", {}).command("Write", (_s, data: { text: string }) => [{ type: "Written", data }]);
notes.command("Write").tool({
  description: "Writes a note",
  input: { type: "object", properties: { text: { type: "string" } }, required: ["text"] },
  once: "args",
});
const kernable = new Kernable();
await kernable.app({ service: "notes", domains: [notes], mcp: { context: { senderIdentity: "carol" } } }).run();
kernable.close();

# 11. An AI agent

Customers want to order by talking to an assistant: "add twelve pears to my order". The assistant
is an AI model, and it may misunderstand. Here the shop offers some of its commands and a query as
**tools** over the Model Context Protocol (MCP), which assistants such as Claude or ChatGPT speak.
The model proposes; the shop's rules decide, as for any other request: the guard of part 6 still
lets a customer touch only their own orders, and a large order waits for the customer's approval.

This part builds on the shop of parts 2 to 7 (the worker, the read models, the reactor and the
guard). See [AI agents over MCP](../../how-to/mcp) for every option.

## The tools

A new process, `agent`, describes what an agent may call. It declares the tools on the domain by
name; it runs no aggregate itself, so each tool names the aggregate the worker runs:

::: code-group
<<< @/examples/shop/ts/agent.ts#tools [agent.ts]
<<< @/examples/shop/py/agent.py#tools [agent.py]
<<< @/examples/shop/rs/src/bin/agent.rs#tools [agent.rs]
<<< @/examples/shop/go/agent/main.go#tools [agent/main.go]
:::

Only these four are offered from the shop: the model never sees `Register`, `Erase` or the
passwords. The SDK adds the kernel's event and process tools (`kernable_GetEvents`, ...): the shop's
guard does not check them, so the agent process offers them only on `127.0.0.1` and says so when
it starts (see [AI agents over MCP](../../how-to/mcp#the-kernel-s-events-and-process-cases)). Every
call is checked against its input schema before it is sent, and every command tool gets a
`request_id`: a model that retries after a timeout sends the same one, and the order changes once.

## Serve them

The agent process is an app with MCP switched on. Who the customer is comes from the request:

::: code-group
<<< @/examples/shop/ts/agent.ts#serve [agent.ts]
<<< @/examples/shop/py/agent.py#serve [agent.py]
<<< @/examples/shop/rs/src/bin/agent.rs#serve [agent.rs]
<<< @/examples/shop/go/agent/main.go#serve [agent/main.go]
:::

Start it beside the shop's other processes. It serves at `http://127.0.0.1:7700/mcp`;
`KERNABLE_MCP` switches it off or elsewhere without a code change (`KERNABLE_MCP=off`,
`KERNABLE_MCP=http:7800`). Every call is a normal command or query of the shop, signed with the
agent process's key, with the customer as `senderIdentity` and the client in the attributes
(`mcp.client`, `mcp.tool`): the guard decides, and the log records who did what.

## An agent orders

An AI client sends what this script sends: JSON-RPC over HTTP. It works for customer `c1`:

<<< @/examples/shop/ts/part11.ts#agent [part11.ts]

Twelve pears are more than the tool lets the agent order alone. The call answers with an approval
ID instead; the customer approves in the shop's own app, and the held command runs, once:

<<< @/examples/shop/ts/part11.ts#approve [part11.ts]

<<< @/examples/shop/ts/part11.out{text} [output]

The agent's two calls with `request_id` `r2` added two apples once. The wrong quantity never
reached the shop, and `c2` was refused by the guard, as a person would be.

## Connect an assistant

An assistant that starts your app itself talks over stdin and stdout instead: in its MCP
configuration, run the agent process with `KERNABLE_MCP=stdio` and pass the customer in
`mcp.context`. Over HTTP, put your real sign-in into `authenticate`.

Next, see [AI agents over MCP](../../how-to/mcp) for retries, approvals and what the model hears.

# Build

How kernable works, and how to write and change an application on it. The [tutorials](../start/) show the same ideas in code; [Run](../run/) covers production, and the [reference](../reference/) has the details.

## How kernable works

| Page | Covers |
|---|---|
| [How kernable works](./how-it-works) | What the kernel does and what your processes do; commands, events and queries; aggregates, read models, reactors, middleware and processes, and when you need a process |
| [Event sourcing in kernable](./event-sourcing) | Aggregates, commands, events, and how it differs from CRUD |
| [Domains](./domains) | What a domain holds, its rules, how it relates to services, a code layout |
| [Order and consistency](./consistency) | One command per aggregate, listener order, settling; unique keys and conditions across aggregates |
| [Queries and middleware](./queries-and-middleware) | Why every read goes through the kernel, and how checks fail closed |
| [Business processes](./processes) | Flows across commands, events and queries, run by the kernel and shown in its UI |
| [Data over time](./data) | Event versions, formats, the vault, snapshots |

## Write your application

| Guide | When you need it |
|---|---|
| [Test your domain](./test-domain) | You want to test aggregates without a kernel, or against a real one. |
| [Schedule a command](./schedule) | A command should run later: a timeout, a reminder, a deadline. |
| [Passwords and other secrets](./secrets) | A command carries a value that must never be stored. |
| [Store files and cache values](./data-and-cache) | A domain needs files (an invoice PDF) or values that expire (a rate limit). |
| [AI agents over MCP](./mcp) | AI agents should call some of your commands and queries as tools, within your rules. |
| [Kits](./kits/) | Your application needs tenants, people who sign in, roles and invitations, as code you own. |

## Change it later

| Guide | When you need it |
|---|---|
| [Change an event's format](./event-versions) | An event must carry something new, but stored events stay as they are. |
| [Rebuild a read model](./rebuild-read-model) | You fixed a handler bug, or a read model should hold something new. |
| [Remove a listener, middleware or aggregate](./remove-listener) | You stop running something, and the kernel should stop waiting for it. Covers memberships. |

Background: [compared with other systems](./comparison).

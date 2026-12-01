# How kernable works

kernable splits an application into a **kernel** and **your processes**.

<FlowDiagram name="architecture" bare :autoplay="false" />

**The kernel** (Rust, one process per store) owns everything that must be right for every application:

- it checks every signature and every key's grant;
- it queues commands, one at a time per aggregate, and hands them to workers;
- it commits events atomically, on the version they were based on, into a hash chain;
- it delivers events to listeners in a fixed order and waits for them when a submit settles;
- it routes queries to the read model that answers them and runs the middleware chain;
- it keeps personal data in the vault and snapshots in their own store, and serves files and a shared cache;
- it knows each **service's membership**: which workers, listeners and middlewares the service consists of, so it waits for exactly those ([Remove a listener, middleware or aggregate](./remove-listener));
- it shows all of this live in a browser: its [UI](../run/monitor#the-ui) maps services, aggregates, events and listeners, lists the connections, and shows any aggregate's history.

**Your processes** own the business logic and nothing else:

- **Workers** run aggregates: given the history and a command, they return new events or a rejection.
- **Listeners** receive events in order: **read models** keep views and answer queries, **reactors** cause side effects and follow-up commands, a **middleware** checks requests.
- **Clients** submit commands and ask queries.

Processes talk to the kernel over gRPC: workers and listeners keep one stream open each, clients make single calls. Any language with gRPC can take part; TypeScript, Python, Rust and Go have SDKs.

## Three kinds of messages

- **A command is a request:** "open account a-17", "activate account a-17". It goes to one aggregate, which may refuse it (`Rejected`, with a code). Your app sends most commands; a reactor or a process may send them too.
- **An event is a fact:** "account a-17 was opened". Only the aggregate writes it, when it accepts a command. Events are never changed or deleted, and every reader gets them in order.
- **A query is a question:** "what is the state of account a-17?". A read model answers it from the events it has read.

## The pieces, in the order you build them

You always write aggregates; the rest you add when you need them. **A process is optional**: most commands come straight from your app, and many applications have no process at all.

<FlowDiagram name="pieces" loop bare silent />

| Piece | Turns | You write it | Tutorial |
|---|---|---|---|
| **Aggregate** | commands into events: it checks the rules and decides | always: it is the core of every application | [Commands and events](../start/shop/2-commands) |
| **Read model** | events into answers to queries | when anything reads: your frontend, your API | [Queries](../start/shop/3-queries) |
| **Reactor** | an event into an action: an email, a call to another service, a command | when one event should lead to one thing | [A reactor](../start/shop/4-reactor) |
| **Middleware** | nothing: it lets a command or query through, or refuses it | when who may do what depends on more than the key | [Authorization](../start/shop/6-authorization) |
| **Process** | events into the next command, over several steps and over time | when a flow waits for things, has deadlines, and you want to see where each case stands | [A business process](../start/shop/10-process) |

The aggregate stays the authority over its data. A reactor or a process sends ordinary commands to it, exactly as your app would, and the aggregate checks its rules every time: neither can do anything the aggregate does not allow.

## Do you need a process?

| If you think | Write |
|---|---|
| "When X happens, do Y." (When an account is opened, send a welcome email.) | a **reactor** |
| "After X, wait for Y; if it does not come within a deadline, do Z." (After the KYC check is requested, wait for a decision; after 3 days, escalate.) | a **process** |
| "Show me how many onboardings are stuck, and where." | a **process**: its cases and statistics are in the UI |

A reactor keeps no state between events. A process keeps one **case** per key (here: per account), knows which step it is at, and sets timers. If you notice you are building a read model that remembers "where each account stands" so that a reactor knows what to do next, that is a process.

[Business processes](./processes#an-example-onboarding-an-account) shows the pieces working together on one example: onboarding an account.

## A command's way

<FlowDiagram name="hero" loop bare silent />

What happens to one command, say `shop.PlaceOrder`:

1. **Sent.** A client signs the command with its own key and submits it. A client is just one of your processes: an API, a script, or a reactor reacting to an event.
2. **Checked.** The kernel verifies the signature and checks that the key's grant allows this command type. Then the middleware chain decides, in order; the first rejection refuses the command, and a refused command is never stored.
3. **Stored and queued.** The kernel stores the command and queues it behind the other commands of the same aggregate: one command per aggregate at a time, so nothing overtakes. Two clients changing the same cart run one after the other; different carts run in parallel.
4. **Executed.** A worker gets the command with the aggregate's history, or a snapshot plus the events after it. It runs your handler and returns new events, or a rejection. It signs its result; it changes nothing itself.
5. **Committed.** The kernel appends the events on the version they were based on, atomically, and extends the hash chain. If another command came first, the worker runs it again on the new history.
6. **Delivered.** Listeners get the events in a fixed order: read models (order 0) first, then reactors (order 10), each acknowledging what it has processed.
7. **Settled.** The submit returns once every listener has acknowledged. So the next query, from any process, already sees the change: there is no polling and no "eventually".

The same as a sequence:

```mermaid
sequenceDiagram
  participant C as client
  participant K as kernel
  participant M as middleware
  participant W as worker
  participant R as read model
  C->>K: Submit (signed)
  K->>K: check signature, grant
  K->>M: check
  M-->>K: pass
  K->>K: store command, queue it
  K->>W: Execute (history, snapshot)
  W-->>K: Result (events, signed)
  K->>K: commit, extend the hash chain
  K->>R: events, in order
  R-->>K: ack
  K-->>C: committed and settled
```

## A query's way

<FlowDiagram name="query" loop bare silent />

What happens to one query, say `shop.GetCart`:

1. **Asked.** A client signs the query with its own key and sends it. Like commands, every query goes through the kernel, also when the read model runs in the same process: a shortcut would be the one place where authorization does not apply.
2. **Checked.** The kernel verifies the signature and checks that the key's grant allows asking this query type. Then the middleware chain runs, exactly as for a command; the first rejection refuses the query.
3. **Routed.** The kernel picks a connected read model that answers `GetCart`. If several do, it spreads the queries over them: that is how a read model scales. With `minPosition` (e.g. the position of a `committed` submit), it waits until the read model has processed that event.
4. **Answered.** The read model gets the query on its stream, in order with its events, so its answer reflects every event it was sent before. It answers from its own state, or rejects (`not_found`). Answers are not signed: they travel on the read model's authenticated stream and are not stored.
5. **Checked after.** A middleware after the query sees the request and the answer, and may refuse it instead, for example a cart that belongs to another customer.
6. **Returned.** The client gets the answer or the rejection. After a settled submit, it already shows the change. If no read model answers within `--query-timeout-ms`, the client gets an error.

The same as a sequence:

```mermaid
sequenceDiagram
  participant C as client
  participant K as kernel
  participant M as middleware
  participant R as read model
  C->>K: Query (signed)
  K->>K: check signature, grant
  K->>M: check (before)
  M-->>K: pass
  K->>R: query, after the events it has processed
  R-->>K: answer
  K->>M: check (after), with the answer
  M-->>K: pass
  K-->>C: answer
```

## What the kernel does not do

The kernel never interprets payloads: commands, events and queries are JSON your processes write and read. That is what lets every process be in another language.

**Limits.** One kernel serves one store; several kernels can [share the tenants](../run/partitions), each tenant on one of them. A kernel restarts in seconds and loses nothing (see [Failures and recovery](../run/failures)), and a [standby](../run/standby) holds every write the primary told anyone of; with a witness, it takes over by itself.

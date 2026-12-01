# Reference

Look things up here; the [concepts](../build/) explain why they are so. Most pages are generated from the sources and checked in every build, so they match the code they ship with: the flags, the CLI, the protocol, the metrics and the three SDKs. [Signatures](./signing) is included from `proto/SIGNING.md`. [Errors](./errors) is written by hand, and the build fails if a rejection code in the sources is missing from it.

| Page | What it covers |
|---|---|
| [kernable start](./configuration) | Every flag and environment variable of the kernel, with defaults, by topic: trust, stores, network, timeouts; `--dev` |
| [CLI](./cli) | The `kernable` command: run the kernel; keys, grants, revocation and certificates; apply a membership and list services, workers, listeners and schemas; verify and checkpoint a store; remove registrations, rekey the vault; submit a command |
| [TypeScript SDK](./sdk-typescript) | `@kernable/sdk` |
| [Python SDK](./sdk-python) | `kernable-sdk` on PyPI (`import kernable`) |
| [Rust SDK](./sdk-rust) | `kernable-sdk` on crates.io (`use kernable`) |
| [Go SDK](./sdk-go) | `github.com/kernable/kernable/sdks/go` (`import kernable "…"`) |
| [Protocol](./protocol) | The gRPC services and messages (`kernable.v1`), for writing an SDK |
| [Signatures](./signing) | Signed byte layouts, the hash chain, vault references, test vectors |
| [Errors](./errors) | Rejection codes and gRPC statuses, and what a client should do about each |
| [Metrics and health](./metrics) | Prometheus metrics, `/health` and `/ready` |
| [Write an SDK](./new-sdk) | Implementing a client for a language without an SDK |
| [kernable node and project.toml](./node) | What `kernable node` does, and every setting of its `project.toml`: services, images, limits, network, hardening, secrets, metrics, two machines |
| [Managed nodes](./managed-node) | How `kernable node` joins a control point, pulls signed settings (a fixed list) and reports |

The kernel's UI in a browser (`--ui-listen`) has no reference page: [Monitor kernable](../run/monitor#the-ui) describes it.

kernable Cloud: the [Cloud API](./cloud-api) and the [Cloud CLI](./cloud-cli).

[Benchmarks](./benchmarks): what kernable's own measurements found for backups and restores, a standby, and partitions.

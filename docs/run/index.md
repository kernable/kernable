# Run

Running kernable in production: on your own servers, safely, and watched. Most of it applies the same with [kernable Cloud](../cloud/), which adds a sealed copy, backups and monitoring.

## Deploy

| Guide | When you need it |
|---|---|
| [Run kernable on your own servers](./self-host) | From a bare Linux machine to a node that starts with it: install, a user, keys, systemd, the firewall. Every setting of the node: [kernable node and project.toml](../reference/node). |
| [Deploy, upgrade and roll back](./deploy) | You put a new version of a service into production, upgrade the kernel, or run versions side by side and switch back. |
| [Monitor kernable](./monitor) | You want metrics, health checks, alerts and logs, or a reactor parked events. |
| [Run kernable on Windows](./windows) | You develop on Windows, or run one kernel on a Windows machine: install, start, what differs. |

## Keep data safe

| Guide | When you need it |
|---|---|
| [Back up, restore and move](./backup) | You set up backups, restore, or move a kernel with export and import. |
| [Previews and copies](./previews) | A preview or a test needs production's history without its personal data. |
| [Failures and recovery](./failures) | What happens when something crashes, what kernable guarantees, and how to find the cause. |

## Security

| Page | Covers |
|---|---|
| [Trust and keys](./keys) | Keys, grants, signatures, the hash chain; each service its own key; changing, revoking or replacing a key |
| [Mutual TLS with your own PKI](./tls) | TCP with your own CA instead of development certificates |
| [Handle an erasure request](./erasure) | A person asks you to erase their personal data. |
| [Compliance](./compliance) | The technical controls kernable covers for ISO 27001, SOC 2, the GDPR and others, and where it stops |

## Availability and scale

| Guide | When you need it |
|---|---|
| [Run a standby](./standby) | A second kernel should hold every write and take over when the primary's machine is lost. |
| [Run read-only copies](./readers) | Queries should spread over more machines while one writer takes the commands; the same listener on several machines. |
| [Relays](./relays) | Readers run where they cannot reach the writer. |
| [Share tenants across kernels](./partitions) | One kernel is not enough for all your tenants. |

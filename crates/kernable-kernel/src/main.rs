#![cfg_attr(not(test), deny(clippy::unwrap_used))]

use std::{
    collections::HashMap,
    fs,
    io::{self, IsTerminal, Write},
    path::Path,
    process::ExitCode,
    sync::Arc,
    time::Duration,
};

use kernable_core::{
    proto::{
        ApplyRequest, Attribute, Command, ExportRequest, ListenerRecord, MapRequest, Membership,
        MoveStatusRequest, Partition, PartitionMap, Permission, PromoteRequest, PushGrantRequest,
        RetryRequest, RevokeRequest, SubmitRequest, SwitchoverRequest, TenantMove, TenantPartition,
        When, WorkerRecord, command_result::Outcome, command_service_client::CommandServiceClient,
        export_service_client::ExportServiceClient, listener_service_client::ListenerServiceClient,
        membership_service_client::MembershipServiceClient,
        partition_service_client::PartitionServiceClient,
        replication_service_client::ReplicationServiceClient,
        trust_service_client::TrustServiceClient,
    },
    signing, transport,
};
use kernable_kernel::{
    BoxError, Config, GRANT_HEADER, Kernel, MAX_MESSAGE_BYTES, backup, config, export, grants,
    node, now_ms, partitions::partition_of, push, relay, serve, standby, witness,
};
use prost::Message;
use tracing_subscriber::EnvFilter;
use zeroize::Zeroizing;

const USAGE: &str = "usage:

Run the kernel:
  kernable start --root <root.pub> [<flag> <value>]...
  kernable start --dev [<flag> <value>]...
                                          Runs the kernel in the foreground, trusting grants signed
                                          by the root keys; the flags are listed by kernable start
                                          --help. On Unix, SIGHUP reads the instance key again.
                                          SIGTERM or SIGINT refuses new requests, lets running ones
                                          finish and stops; SIGTERM to a pair's primary hands its
                                          role to the standby in sync first. SIGUSR1 stops the same
                                          way, never handing over (a new binary takes the stores
                                          over). --dev is for trying kernable out: it
                                          creates root.key, instance.key, app.key and app.grant in
                                          the working directory if missing (app may do everything)
                                          and defaults to --root root.pub, --ui-listen
                                          127.0.0.1:7234 and --durability normal. With --reader <writer>[,<writer>] it runs as a
                                          reader, a read-only copy of the writer (started with
                                          --readers on): it catches up, from --from-backup if it
                                          is new, then answers queries from its copy and forwards
                                          commands. Exit 2 on invalid flags; exit 1 if the kernel
                                          stops on an error (a reader whose copy no longer
                                          continues its writer's log: start it again).
  kernable demo [--ui-listen <addr>]      Runs kernable for presentations: a kernel on a new store
                                          in a temporary directory, with a small bank built in,
                                          shown step by step on the Stage at http://<addr>/demo
                                          (default 127.0.0.1:7234). Reset starts again on a new
                                          store; Ctrl-C ends it and removes everything.

Keys and trust:
  kernable keys new <name>                Writes <name>.key (the secret key, readable by the owner
                                          only, never overwritten) and <name>.pub (the key ID), and
                                          prints the key ID. A kernel's one key is such a key
                                          (kernable start --instance-key).
  kernable keys vault <instance.key> <file>
                                          Writes the vault key derived from an instance key to
                                          <file> (never overwritten): what kernable restore, export,
                                          import, copy or vault rekey take as --vault-key, or a
                                          reader as --from-backup-vault-key, without the instance
                                          key itself.
  kernable grant <root.key> <name.pub> [--succeeds <old.pub>] [--delegated] <permission>...
                                          Writes <name>.grant, signed by the root key, and prints
                                          its permissions. A permission is <action>=<type>,<type>...
                                          or a bare <type> for every action. Actions: submit run
                                          subscribe listen query answer check privileged vault_read
                                          vault_erase data_read data_write cache manage replicate
                                          read export backup reserved_order process copy. A type is *,
                                          <domain>.* or <domain>.<Type>; manage takes service names,
                                          process takes process names (<domain>.<name>), privileged
                                          takes bypass_authorization; replicate (a standby), read
                                          (a reader), export, backup and reserved_order (negative
                                          listener orders, for kits) take *; copy takes copies'
                                          names at a relay (a pusher hands that copy's key to the
                                          key, sealed: kernable push --root).
                                          --succeeds lets this key take over the aggregates and
                                          listeners registered with <old.pub>. A newer grant for the
                                          same key replaces the older one. grant=<action>,... lets
                                          a key grant those actions to others (never * or grant;
                                          not part of *). --delegated: <root.key> is such a key, not
                                          a root; its own grant (<root>.grant beside it) goes along,
                                          and the kernel takes the grant for those actions only.
  kernable revoke <addr> <root.key> <key.pub> <since>
                                          Revokes a key for good from <since> on (UTC, like
                                          2026-10-27T09:00:00Z): the kernel refuses it, ends its
                                          connections and rejects its queued commands accepted since
                                          then (key_revoked). The kernel must be running.
  kernable push-grant <addr> <name.grant>
                                          Takes a grant into effect on a running kernel at once,
                                          as presenting it does. Pushing a delegate's newer grant
                                          that names fewer actions narrows what it granted: the
                                          kernel drops those grants and ends the sessions that
                                          relied on them, and passes it to its standby and readers.
  kernable witness --listen <addr> --root <root.pub> --state <file> --generation <file> [--lease-ms <ms>] [--tls-...]
                                          Runs the witness of a pair of kernels started with
                                          --witness: it decides which one is the primary, renews
                                          the primary's lease (3000 ms by default) and lets the
                                          standby in sync take its place when the lease runs out.
                                          It keeps the term and the roles in <file> (default
                                          witness.state); listens on 127.0.0.1:7300 by default,
                                          elsewhere only with mutual TLS (--tls-cert, --tls-key,
                                          --tls-client-ca). --generation: its generation (below),
                                          checked against the roots and sent with every answer;
                                          every witness has one.
  kernable witness generation <root.key> <generation> <witness-address>
                                          Writes witness.generation: the generation of the witness
                                          the kernels of a pair reach at <witness-address> (as
                                          they name it in --witness), signed by the root key. A
                                          new pair starts with 1, for its witness and both
                                          kernels (--witness-generation); a witness that replaces
                                          a lost one gets a higher one, and kernels that have seen
                                          it ignore older witnesses.
  kernable relay --dir <dir> (--allow-push <key.pub>[,<key.pub>] [--allow-read <key.pub>[,<key.pub>]] | --access <file>) [--listen <addr>] [--tls-...] [--compact-at <bytes>|off]
                                          Runs a relay: it keeps copies of writers' records in
                                          <dir> (one directory per copy), taken from pushers whose
                                          keys --allow-push names (kernable push), and serves each
                                          to readers (kernable start --reader <relay> --reader-copy
                                          <copy>) whose keys --allow-read names. Each proves its
                                          key; no grant counts here. It applies and checks nothing:
                                          readers check every record against the writer's
                                          checkpoints. A relay several customers share takes
                                          --access <file> instead: per copy each key with its role
                                          and state ([copies.<copy>.keys] '<key ID>' = { role =
                                          'push' | 'read', state = 'active' | 'stopped' |
                                          'revoked' }), read at every check; only an active key is
                                          let in, a connection it holds ends within seconds of a
                                          change, and a copy it does not name is refused. Listens on 127.0.0.1:7400 by
                                          default, elsewhere only with TLS (--tls-cert, --tls-key:
                                          a public CA's certificate serves clients with no
                                          certificate of their own, who reach it as
                                          https://<host>:<port>; --tls-client-ca adds mutual TLS).
                                          A copy whose log holds at least --compact-at bytes
                                          (256 MiB by default) and twice its image is compacted:
                                          the relay asks its pusher for a fresh image of the
                                          writer and swaps in a log of that image and the records
                                          after it; readers following it go on record by record,
                                          new ones start from the image. off: never.
  kernable approve <root.key> <copy> <instance.pub|ID> [--out <file>]
                                          The root key's approval that the kernel's key may write
                                          the copy's partition (<copy>.approval by default), for a
                                          writer taking the copy over (kernable start --approval);
                                          readers and standbys that trust the root accept it
  kernable relay rotate <file>            Replaces the copy key in <file> (the pusher's
                                          --copy-key) by a new one, the old one kept beside it as
                                          <file>.<ID>.old. The pusher pushes with the new one
                                          within seconds and the copy begins anew under it; its
                                          readers, finding another key, ask for the new one and are
                                          handed it if their grant allows copy=<copy>. Rotate
                                          after a reader's key or the copy key itself may have
                                          leaked, once that key is revoked.
  kernable relay key <file>               Writes a new copy key (hex, mode 600): the pusher seals
                                          what it sends a relay with it (--copy-key) and the
                                          copy's readers open it (--reader-copy-key). The relay
                                          never holds it: it sees records' positions, hashes and
                                          sizes, nothing else.
  kernable push --follow <addr>[,<addr>] --instance-key <key> --to <relay> --copy <name> --copy-key <file> [--root <root.pub>]... [--start-anew <position>]
                                          Follows the writer at <addr> (started with --readers on;
                                          both kernels of a pair, comma-separated) as a reader and
                                          sends every record, sealed with the copy key, to the copy
                                          <name> at the relay <relay> over a connection it opens
                                          itself, until stopped. <key> is
                                          the writer's own instance key; it needs a grant for read
                                          on * (the grant file next to it is sent along, read again
                                          on every connection) and must be one the relay takes as
                                          the copy's pusher (--allow-push, or role push). The writer keeps its
                                          records until the copy holds them. Beside the push it
                                          takes the writes the copy's readers send through the
                                          relay and makes them on the writer. With --root (the
                                          project root key; repeatable or comma-separated) it hands
                                          the copy key to a new instance that asks through the relay
                                          and whose grant from that root allows copy=<name>: sealed
                                          to that instance's own key, signed by <key>; the relay
                                          never sees it. Without --root the copy key reaches readers
                                          by your own means only.
                                          When the writer's log no longer
                                          continues the copy, it pushes nothing and says so (the
                                          copy keeps its history); --start-anew with the copy's
                                          position it named empties the copy so it begins anew
                                          from the writer. Connections use KERNABLE_TLS_*, as the
                                          SDKs do.
  kernable partitions apply <addr> <key> <map.json>
                                          Applies a partition map on the control partition at
                                          <addr>: {'epoch': 2, 'partitions': {'p1': ['host:7233'],
                                          'p2': [...]}, 'default': 'p1', 'control': 'p1',
                                          'tenants': {'acme': 'p2'}} (JSON, with double quotes).
                                          Tenants not listed live on
                                          the default partition; the epoch must grow with every
                                          map. <key> needs a grant for manage on *. The other
                                          partitions take it from the control partition.
  kernable partitions show <addr> <key>   Prints the partition map the kernel at <addr> holds.
  kernable partitions move <addr> <key> <tenant> <to>
                                          Moves <tenant> with its data to partition <to>: applies
                                          a map that marks it moving on the control partition at
                                          <addr>, waits until <to> has copied it, then applies the
                                          map with the tenant on <to>. Meanwhile the tenant's
                                          requests are answered UNAVAILABLE. Run it again to finish
                                          a move it did not. <key> needs manage on *.
  kernable promote <addr> <key>           Makes the standby at <addr> (started with --follow) the
                                          primary: it stops following and serves. A reader is
                                          never promoted. <key> needs a
                                          grant for manage on *. Promote only a standby whose
                                          primary is gone: a primary that still runs is fenced (it
                                          tells nobody of a write from then on), and rejoins as a
                                          standby of the new one. Without a witness, a standby the
                                          primary never told it is in sync is refused: the primary
                                          may have told writes it lacks.
  kernable switchover <addr> <key>        Hands the primary role over to the standby in sync now:
                                          the primary at <addr> refuses new requests (the SDKs retry
                                          them on the other kernel), lets running ones finish, and
                                          waits until the standby holds every record (at most 10 s).
                                          In a pair (--witness) it tells the witness; without one it
                                          tells the standby on its stream. The standby serves at
                                          once, and the old primary stops: in a pair, started again,
                                          it follows; without a witness, it starts only with
                                          --follow. For updates and moves: update or start the
                                          standby, switch over, update or retire the old primary.
                                          <key> needs a grant for manage on *.
  kernable switchover --socket <admin.sock>
                                          The same on the primary's local socket (--admin-socket),
                                          with the same checks and no key: whoever reaches the
                                          socket (the kernel's user, root) may switch over.
  kernable certs new <dir> <client>...    Writes a development CA (ca.tls.crt), a kernel certificate
                                          (kernel.tls.crt, kernel.tls.key) and a certificate per
                                          <client> (<client>.tls.crt, <client>.tls.key) to <dir>,
                                          for mutual TLS. The CA key is not kept: issue a new set to
                                          add clients. Production brings its own PKI.

Deploy and inspect:
  kernable apply <addr> <key> <manifest.json> [--deployment <version>] [--wait <seconds>]
                [--force]
                                          Applies a service's membership: a JSON manifest with
                                          service, workers, listeners, middlewares, processes,
                                          metadata and deployment (or --deployment): the code
                                          version that serves the service from now on. Its workers
                                          run the commands and its read models count; the other
                                          deployments' stay connected and idle. Applying an earlier
                                          deployment's membership rolls back. A process the
                                          service's membership listed before and no longer lists
                                          starts no new cases.
                                          A switch to another deployment waits until it has caught
                                          up: its listed workers connected, its listed read models
                                          within --deployment-switch-lag events of the head (at
                                          once for a deployment that served before). Before, it is
                                          refused (not_caught_up, exit code 3) naming what it waits
                                          for; --wait tries again for up to that many seconds,
                                          --force switches at once.
                                          Signed with <key>, whose grant needs manage=<service>; the
                                          grant file next to the key (app.grant for app.key) is sent
                                          along. The kernel must be running. Once per deploy.
  kernable services <store>               Lists each applied membership: the service, its metadata,
                                          who applied it and when, and the workers, listeners and
                                          middlewares it lists, marking those that never registered;
                                          then the service's dynamic listeners, registered but not
                                          listed.
  kernable workers <store>                Lists the registered aggregate types with their command
                                          types, key, service and when a worker for them was last
                                          seen.
  kernable listeners <store>              Lists the registered listeners with order, position, event
                                          types, key, service, middleware and when they were last
                                          seen. A listener its service's membership does not list is
                                          marked: it counts for nobody.
  kernable listeners parked <store>       Lists the events listeners parked: the listener, position,
                                          event type, code, attempts, when, whether a retry is
                                          asked for, and the message (for a handler error only the
                                          error's type; the listener's log has the rest).
  kernable schemas <store>                Lists the highest stored schema version per event type.
  kernable deployments <store> [--json]   Lists the deployments (code versions) that wrote events
                                          or registered read models: first and last position and
                                          how many events each wrote, its read models; then the
                                          deployment each service's membership names. --json:
                                          {deployments: [{deployment, events, firstPosition,
                                          lastPosition, lastAt, listeners}], services: [{service,
                                          deployment}]}.
  kernable deployments drop --socket <path> <deployment> [--force] [--json]
                                          Forgets a deployment's read model and middleware
                                          registrations (with their positions) and its snapshots
                                          while the kernel runs, through its local socket
                                          (--admin-socket); its events stay, the kernel logs it.
                                          Refused (exit code 3) for the deployment a membership
                                          names (serving) and for one with a worker or read model
                                          connected (running); one that wrote events (it served,
                                          a rollback may need it, and the kernel does not know an
                                          operator's grace period) only with --force
                                          (served_before). --json: {deployment, readModels,
                                          snapshots, forced}, or {error, message} when refused.
  kernable deployments since <store> <position>|--at <time> [--version <v>] [--json]
                                          What was written after <position> (or since the UTC
                                          <time>), to check before a rollback: per event type,
                                          schema and deployment the events and aggregates, marked
                                          NEW TYPE or NEW SCHEMA where no earlier event had them
                                          (an older deployment refuses commands on those
                                          aggregates: unknown_history); then scheduled commands and
                                          process timers stored since and still due, running
                                          process cases that moved, and process versions
                                          registered. --version: only that deployment's events.
                                          --json: the schema in the deployments how-to.
  kernable processes list <store>         Lists the registered business processes: name, newest
                                          version, state (active or removed), as whom it acts
                                          (ProcessService.Act; else process:<name>), and when and
                                          by which key the newest version was registered.
  kernable processes show <store> <name> [<version>]
                                          Prints a process's model as registered, the newest
                                          version or <version>, as indented JSON. Exit 1 if there
                                          is no such process or version.

  kernable processes cases <store> <process> [--state running|waiting|incident|ended]
                                          Lists the cases of a process: tenant, case ID, state
                                          (running: a command sent or a query asked; waiting: for an
                                          event or a time; incident; ended) and the step it is at
                                          (or how it ended). Reads every event, also with the kernel
                                          stopped; the UI's Processes view shows them live.
  kernable processes case <store> <process> <case>
                                          Prints a case's events as a timeline: when, version, event
                                          type and its data.

Processes, with the kernel running:
  kernable processes retry|skip|cancel <addr> <key> <process> <case> [--tenant <tenant>]
                                          Resolves a case's incident: retry runs its step again,
                                          skip goes on to the step's next step, cancel ends the case
                                          (also without an incident). Signed with <key>, whose grant
                                          needs process=<process>; the grant file next to the key is
                                          sent along. --tenant names the case's tenant when its ID is
                                          used in several.
  kernable processes remove <addr> <key> <name>
                                          Removes a process: it starts no new cases, its running
                                          cases finish; registering it again makes it active.
                                          Signed with <key>, whose grant needs process=<name>; the
                                          grant file next to the key is sent along. Exit 1 if it was
                                          removed already.

Parked events, with the kernel running:
  kernable listeners retry <addr> <key> <listener> <position|--all>
                                          Delivers the listener's parked event at <position> again,
                                          or all of them, the next time it is connected; if it
                                          fails again, it is parked again. Signed with <key>, whose
                                          grant needs manage=<service> of the listener (manage=*
                                          for one without a service); the grant file next to the
                                          key is sent along. Exit 1 if none of them is parked.
  kernable listeners dismiss <addr> <key> <listener> <position|--all>
                                          Removes the parked event at <position>, or all of them,
                                          without delivering them again. Like retry otherwise.

Check the store:
  kernable verify <store> <kernel.pub>...
                                          Recomputes the hash chain and checks every checkpoint and
                                          signature, with every key the kernel ever had: give all
                                          its .pub files. Read-only, so the kernel may run. Prints
                                          the counts, PROBLEM and SUSPECT lines, then OK or
                                          TAMPERED. Exit 0: intact. Exit 1: tampered, or the check
                                          failed. Exit 2: intact, but something was signed by a key
                                          at or after its revocation (SUSPECT lines). Events after
                                          the last checkpoint are counted: cutting them off could
                                          not be detected.
  kernable checkpoint <store> <kernel.key>
                                          Signs a checkpoint of the newest event now, as the running
                                          kernel does every --checkpoint-interval-ms. Kernel
                                          stopped.

Export and import:
  kernable export <addr> <key> <file>
                                          Writes everything the running kernel at <addr> holds to
                                          <file>: every record of its store, every file of its data
                                          store and the vault values, which stay encrypted with its
                                          vault key. The kernel signs a checkpoint first. <key>
                                          needs a grant for export on *; the grant file next to the
                                          key is sent along. <file> must not exist; it is written
                                          readable by its owner only, and deleted if the export does
                                          not finish. Snapshots and the cache are not exported.
                                          Prints the counts and the kernel keys that signed the
                                          store.
  kernable export <file> [--store <s>] [--data-store <d>] [--vault-store <v> --instance-key <k> | --vault-key <k>]
                                          The same from stores read directly, kernel stopped. The
                                          flags name the stores as for kernable start, with its
                                          defaults; the vault opens with the key derived from the
                                          kernel's --instance-key, or with a vault key from
                                          kernable keys vault. Without either the vault is left
                                          out, which fails if the store refers to vault values.
  kernable import <file> [--store <s>] [--data-store <d>] [--vault-store <v> --instance-key <k> | --vault-key <k>] [--kernel-pub <kernel.pub>]...
                                          Fills new, empty stores from an export, then checks the
                                          store like verify, with the same output and exit codes.
                                          The vault's key must be the source's (its instance key,
                                          or its vault key). The whole file
                                          is checked before anything is written: a copy cut short or
                                          changed, or a wrong vault key, is refused. Without
                                          --kernel-pub, the store is checked with the kernel keys
                                          the export names; compare them with the source's .pub
                                          files, or name those. Keep the source's kernel .pub files
                                          for verify after the kernel runs on the new stores.
  kernable import <file> --mask-vault --instance-key <new file> [--with-files] [--store <s>] [--data-store <d>] [--vault-store <v>] [--kernel-pub <kernel.pub>]...
                                          Makes a masked copy (a preview) from an export: its
                                          records without a vault value, so every personal value
                                          reads as null, as after an erasure. --instance-key names
                                          a file that does not exist: the copy's own, new instance
                                          key, which it writes with its .pub, and a new, empty
                                          vault at --vault-store with the vault key derived from
                                          it. Files are left out unless --with-files. The store is
                                          marked as a copy: a kernel runs it only alone, with that
                                          instance key.

Previews:
  kernable copy <source store> --mask-vault --instance-key <new file> [--files-from <d>] [--store <s>] [--data-store <d>] [--vault-store <v>] [--kernel-pub <kernel.pub>]...
                                          Makes a masked copy (a preview) of a store on this
                                          machine, read in one consistent view, also while its
                                          kernel runs (SQLite): as import --mask-vault, without an
                                          export file and without the source's vault or its key.
                                          --files-from copies the files of that data store too.
                                          Then checks the copy like verify.

Run a node:
  kernable node join <url> <token> [<dir>] --root <root.pub|ID> [--ca <pem>]
                                          Links the node in <dir> (default .) to a control point
                                          (--ca: whose certificate this CA signed, trusted for it
                                          alone) with a one-time join token: makes instance.key
                                          (unless there is one), the kernel's one key, and writes
                                          managed.toml with the project's root (--root) pinned. kernable node
                                          then pulls signed settings every 5 s and reports every
                                          30 s. Settings set only a fixed list: the role and whom
                                          it follows (writer, standby, reader of a writer or of a
                                          copy), the relay and copy a writer pushes to, the kernel
                                          version (versions/<v>/kernable), a reader's maximum lag
                                          and a pair's witness; never keys, grants, secrets or
                                          services. Settings with anything else, not signed by the
                                          settings key pinned at the join, for another node or
                                          older than those held are refused.
                                          It also pulls what the root signed: the grant for its
                                          key (written beside it) and the project's writer
                                          approvals (approvals/), each taken only signed by the
                                          pinned root.
  kernable node <project.toml>            Runs one node of a project: the kernel and, with a
                                          [backup] section, the backup follower, with a [push]
                                          section the pusher to a relay, as child processes
                                          it restarts when they exit. It reads the file again when
                                          it changed (it looks twice a second) or on SIGHUP, and
                                          restarts a child whose command changed or whose binary
                                          was replaced (a kernel hands its stores over to the new
                                          one). SIGTERM or SIGINT stops the children (SIGKILL after
                                          stop-seconds, default 30). The file has [kernel] (flags:
                                          the flags of kernable start without their dashes, env,
                                          binary, image, cpus, memory, stop-seconds), [backup] (to,
                                          key, backup-key, follow, segment-seconds, base-hours,
                                          keep, check-hours, signer, cpus, memory, env), [push] (to,
                                          copy, key, copy-key, root, follow, cpus, memory, env), [pair] (witness,
                                          advertise, peer, kernel-keys,
                                          standby-timeout-ms, witness-generation: this node's
                                          kernel of a pair), [node]
                                          (instance, project, podman, metrics-listen: GET /metrics,
                                          cpus and memory: the instance's total, network: own, the
                                          default, or host), any number of [[secret]] (name, and
                                          file or command) and any number of [[service]] (name,
                                          build, file, command, key, env, secrets, cpus, memory,
                                          stop-seconds, writable, expose): containers built with
                                          podman on the node,
                                          rebuilt on SIGHUP, run after the kernel with KERNABLE_URL,
                                          KERNABLE_INSTANCE and their key. Every child's output comes
                                          out of the node prefixed with its name. Paths are relative
                                          to its directory. Exit 2 if the file is invalid at start.
  kernable expose <socket>=<host:port>... Passes every connection to each Unix socket on to its
                                          address, both ways: a node runs it in an instance's pod,
                                          for a service's port to be reached through the socket.

Continuous backup:
  kernable backup key <file>              Writes a new backup key (32 random bytes in hex) to
                                          <file>, readable by its owner only; never overwrites one.
                                          Keep it apart from the backups, as you keep the root key:
                                          without it a backup cannot be read.
  kernable backup --follow <addr>[,<addr>] --key <key> --to <target> --backup-key <file> [--segment-seconds <s>] [--base-hours <h>] [--keep <n>] [--check-hours <h>] [--status-file <file>] [--signer <url>] [--signer-key <file>]
                                          Follows the kernel at <addr> (started with --backup on;
                                          both kernels of a pair, comma-separated) and writes its
                                          records to <target>, encrypted with the backup key, until
                                          stopped: a base, then a segment every --segment-seconds
                                          (default 5) or 16 MiB, a new generation every
                                          --base-hours (default 24), the newest --keep (default 7)
                                          kept. <key> needs a grant for backup on *; the grant file
                                          next to it is sent along. <target> is file:<dir> or
                                          s3://<bucket>/<prefix>, with KERNABLE_S3_ENDPOINT,
                                          KERNABLE_S3_REGION, AWS_ACCESS_KEY_ID and
                                          AWS_SECRET_ACCESS_KEY. Vault values stay encrypted with the
                                          kernel's vault key besides. With --check-hours, it also
                                          checks the backup that often, as backup check does, and
                                          logs what it found. With --status-file, it notes there
                                          (JSON) when it last uploaded, up to which record, and when
                                          it last checked and what it found.
                                          With --signer <url> (or KERNABLE_S3_SIGNER), an s3://
                                          target needs no credentials: for every request it asks the
                                          signer for a presigned one, signed with <key> (or
                                          --signer-key, KERNABLE_S3_SIGNER_KEY);
                                          KERNABLE_S3_SIGNER_CA names the CA certificates the
                                          signer's certificate is checked against. While the target
                                          or its signer fails, it logs an error, tries again, and
                                          the kernel keeps the records.
  kernable backup list <target> --backup-key <file> [--signer <url> --signer-key <file>]
                                          Prints the generations of a backup: each base's record
                                          and time, how far its segments reach, and the vault key
                                          its vault values are sealed with (a generation has one;
                                          a kernel whose vault key changed begins a new one).
  kernable backup plan <target> --backup-key <file> [--at <time> | --at-record <n>] [--json <file>] [--signer <url> --signer-key <file>]
                                          Prints what a restore to that point builds from (the
                                          generation and its vault key) and the erasures the
                                          backup holds after it: committed later, they are undone
                                          by such a restore. --json writes the same as JSON.
  kernable backup check <target> --backup-key <file> [--signer <url> --signer-key <file>]
                                          Reads the newest generation all through, without writing
                                          a store: every object opens with the key and decodes, and
                                          the records chain from the base to the last segment.
                                          Prints the record a restore reaches and how old it is;
                                          exits 1 if the backup does not check out.
  kernable restore <target> --backup-key <file> [--at <time> | --at-record <n>] [--reapply-erasures <file>] [--mask-vault [--with-files]] [--signer <url> --signer-key <file>] [--store <s>] [--data-store <d>] [--vault-store <v> --instance-key <k> | --vault-key <k>] [--kernel-pub <kernel.pub>]...
                                          Fills new, empty stores from a backup: the newest
                                          generation that begins before --at (UTC, like
                                          2026-11-04T13:40:00Z) or --at-record, its base, then its
                                          segments up to there (default: everything), then checks
                                          the store like verify, with the same output and exit
                                          codes. The vault's key must be the source's of that
                                          generation's time (its instance key, or the vault key
                                          kernable keys vault derives); the flags name the stores as
                                          for kernable start. Without --kernel-pub, the store is
                                          checked with the kernel keys the backup names. To a
                                          point, it first lists the erasures committed after it:
                                          restored as it was, they did not happen yet. To apply
                                          them again, --reapply-erasures <file> (or yes when
                                          asked) writes them to <file> for kernable erasures apply.
                                          With --signer and --signer-key, it reads an s3:// target
                                          through a signer, as backup list, plan and check do.
                                          With --mask-vault, and --instance-key naming a file that
                                          does not exist yet, it makes a masked copy (a preview)
                                          as import --mask-vault does, with the files only if
                                          --with-files; no vault key of the source is needed.
  kernable backup signer --listen <addr> --to s3://<bucket>/<prefix> --allow <key.pub>[,<key.pub>] [--expires-seconds <s>]
                                          A reference backup signer: answers the signer protocol
                                          over plain HTTP on <addr> with requests presigned with the
                                          credentials of the environment (as for an s3:// target),
                                          valid for --expires-seconds (default 300), for that prefix
                                          and those below it, to the keys --allow names. For tests
                                          and trusted networks; a signing service keeps the
                                          credentials away from the machines it signs for.
  kernable erasures apply <addr> <key> <file>
                                          Submits again each erasing command of the list restore
                                          --reapply-erasures wrote, signed with <key> (granted
                                          submit for those commands), its context kept: the
                                          kernel commits new erasing events and erases the
                                          values. Exit 1 if one is rejected or cannot be sent.

Maintenance, with the kernel stopped:
  kernable listeners remove <store> <name>
                                          Removes a listener and its middleware, so they no longer
                                          count. If a listener connects again under that name, it
                                          starts at the newest event. Exit 1 if there is no such
                                          listener.
  kernable deployments drop <store> <deployment> [--snapshots <url>] [--force] [--json]
                                          Forgets a deployment's read model and middleware
                                          registrations (with their positions) and its snapshots
                                          (default store: next to <store>); its events stay. A read
                                          model of it that connects again rebuilds from the start.
                                          Refused as with --socket: never the serving deployment,
                                          one that served before only with --force. While the
                                          kernel runs, use --socket.
  kernable workers remove <store> <domain.Aggregate>
                                          Unregisters an aggregate type: its commands are refused
                                          (NOT_FOUND) unless a membership lists it. Exit 1 if there
                                          is no such aggregate.
  kernable vault rekey <vault> <old.key> <new.key>
                                          Re-encrypts every vault value with a new vault key (from
                                          kernable keys vault <new instance.key>); then start the
                                          kernel with that instance key. <vault> is the
                                          --vault-store, for example sqlite:vault.db. A key
                                          encrypts at most 2^32 values (each with a random nonce):
                                          the kernel warns at startup past half of that and refuses
                                          new values at the limit, until the vault is rekeyed.

Scripting:
  kernable --version                      Prints the version, the system and the architecture.
  kernable submit <addr> <client.key> <tenant> <domain> <aggregate_type> <aggregate_id> <command_type> <payload>
                                          Signs a command with a new ID and submits it, waiting
                                          until it has settled; the grant file next to the key is
                                          sent along. <payload> is sent as given, usually JSON.
                                          Prints the command ID, then a committed line per event
                                          with its global position, version, type and payload, or
                                          rejected <code>: <message> with exit 1. It cannot seal
                                          vault fields: not for commands with personal or secret
                                          values.

kernable Cloud:
  kernable cloud login | logout | whoami | organizations | members | tokens | projects | audit | usage
                                          Signs in to a kernable Cloud installation by device
                                          code and manages its organizations, members, CI tokens and
                                          projects and reads an organization's audit log through its
                                          account API (--api <url>); kernable cloud help lists
                                          them all.

Arguments and exit codes:
  <addr> is host:port, http://host:port, or unix:<path> on Unix. To reach a kernel over mutual TLS,
  set KERNABLE_TLS_CA, KERNABLE_TLS_CERT and KERNABLE_TLS_KEY to PEM files, as for the SDKs. <store>
  is the kernel's --store: sqlite:<path> or a bare SQLite path. Exit codes, unless a
  command says otherwise: 0 success, 1 failure, 2 unknown command or wrong arguments.";

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

#[tokio::main]
async fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    let outcome = match args.as_slice() {
        ["--version" | "version"] => {
            println!(
                "kernable {} ({} {})",
                env!("CARGO_PKG_VERSION"),
                std::env::consts::OS,
                std::env::consts::ARCH
            );
            return ExitCode::SUCCESS;
        }
        ["start", "--help"] => {
            println!("{}", start_help());
            return ExitCode::SUCCESS;
        }
        ["start", flags @ ..] => {
            let dev = flags.contains(&"--dev");
            let mut flags: Vec<&str> = flags.iter().copied().filter(|f| *f != "--dev").collect();
            let mut notes = None;
            if dev {
                match development_setup() {
                    Ok(n) => notes = Some(n),
                    Err(e) => {
                        eprintln!("error: {e}");
                        return ExitCode::FAILURE;
                    }
                }
                let given = |flag: &str, var: &str| {
                    flags.iter().any(|f| f.starts_with(flag)) || std::env::var_os(var).is_some()
                };
                let root = !given("--root", "KERNABLE_ROOT");
                let ui = !given("--ui-listen", "KERNABLE_UI_LISTEN");
                let durability = !given("--durability", "KERNABLE_DURABILITY");
                if ui {
                    flags.extend(["--ui-listen", "127.0.0.1:7234"]);
                }
                if durability {
                    flags.extend(["--durability", "normal"]);
                }
                if root {
                    flags.extend(["--root", "root.pub"]);
                }
            }
            return match Config::from_args(&flags, |var| std::env::var(var).ok()) {
                Ok(config) => start(config, notes).await,
                Err(e) => {
                    eprintln!("error: {e}\n\n{}", start_help());
                    ExitCode::from(2)
                }
            };
        }
        ["demo"] => demo("127.0.0.1:7234").await,
        ["demo", "--ui-listen", addr] => demo(addr).await,
        ["grant", root, key, permissions @ ..] if !permissions.is_empty() => {
            grant(root, key, permissions)
        }
        ["revoke", addr, root, key, since] => revoke(addr, root, key, since).await,
        ["push-grant", addr, file] => push_grant(addr, file).await,
        ["promote", addr, key] => promote(addr, key).await,
        ["switchover", "--socket", socket] => switchover_local(socket),
        ["switchover", addr, key] => switchover(addr, key).await,
        ["partitions", "apply", addr, key, map] => partitions_apply(addr, key, map).await,
        ["partitions", "show", addr, key] => partitions_show(addr, key).await,
        ["partitions", "move", addr, key, tenant, to] => {
            partitions_move(addr, key, tenant, to).await
        }
        ["witness", "generation", root, generation, address] => {
            witness_generation(root, generation, address)
        }
        ["witness", flags @ ..] => return run_witness(flags).await,
        ["relay", "key", file] => relay_key(file),
        ["relay", "rotate", file] => relay_rotate(file),
        ["approve", root_key, copy, kernel] => approve(root_key, copy, kernel, None),
        ["approve", root_key, copy, kernel, "--out", out] => {
            approve(root_key, copy, kernel, Some(out))
        }
        ["relay", flags @ ..] => return run_relay(flags).await,
        ["push", flags @ ..] => return run_push(flags).await,
        ["node", "join", url, token, rest @ ..] => node_join(url, token, rest),
        ["node", project] => return run_node(project).await,
        ["expose", pairs @ ..] if !pairs.is_empty() => return expose(pairs).await,
        ["backup", "key", file] => backup_key(file),
        ["backup", "list", to, flags @ ..] if !to.starts_with("--") => backup_list(to, flags),
        ["backup", "check", to, flags @ ..] if !to.starts_with("--") => backup_check(to, flags),
        ["backup", "plan", to, flags @ ..] if !to.starts_with("--") => backup_plan(to, flags),
        ["erasures", "apply", addr, key, file] => erasures_apply(addr, key, file).await,
        ["backup", "signer", flags @ ..] => return backup_signer(flags).await,
        ["backup", flags @ ..] => return run_backup(flags).await,
        ["restore", from, flags @ ..] if !from.starts_with("--") => {
            return restore(from, flags).unwrap_or_else(|e| {
                eprintln!("error: {e}");
                ExitCode::FAILURE
            });
        }
        ["keys", "new", name] => keys_new(name),
        ["keys", "vault", instance, file] => keys_vault(instance, file),
        ["checkpoint", store, key] => checkpoint(store, key),
        ["verify", store, keys @ ..] if !keys.is_empty() => {
            return verify(store, keys).unwrap_or_else(|e| {
                eprintln!("error: {e}");
                ExitCode::FAILURE
            });
        }
        ["vault", "rekey", vault, old, new] => vault_rekey(vault, old, new),
        ["export", addr, key, file] if ![addr, key, file].iter().any(|a| a.starts_with("--")) => {
            export_running(addr, key, file).await
        }
        ["export", file, flags @ ..] if !file.starts_with("--") => export_stopped(file, flags),
        ["import", file, flags @ ..] if !file.starts_with("--") => {
            return import(file, flags).unwrap_or_else(|e| {
                eprintln!("error: {e}");
                ExitCode::FAILURE
            });
        }
        ["copy", from, flags @ ..] if !from.starts_with("--") => {
            return copy_store(from, flags).unwrap_or_else(|e| {
                eprintln!("error: {e}");
                ExitCode::FAILURE
            });
        }
        ["certs", "new", dir, clients @ ..] if !clients.is_empty() => {
            match kernable_core::certs::create(std::path::Path::new(dir), clients) {
                Ok(()) => {
                    println!(
                        "wrote ca.tls.crt, kernel.tls.crt/.tls.key and client certificates to {dir}"
                    );
                    Ok(true)
                }
                Err(e) => Err(e.to_string().into()),
            }
        }
        ["listeners", store] => listeners(store),
        ["schemas", store] => schemas(store),
        ["deployments", "since", store, rest @ ..] => deployments_since(store, rest),
        ["deployments", "drop", rest @ ..] => {
            return deployments_drop(rest).unwrap_or_else(|e| {
                eprintln!("error: {e}");
                ExitCode::FAILURE
            });
        }
        ["deployments", store] if !store.starts_with("--") => deployments_list(store, false),
        ["deployments", store, "--json"] if !store.starts_with("--") => {
            deployments_list(store, true)
        }
        ["listeners", "remove", store, name] => remove_listener(store, name),
        ["listeners", "parked", store] => parked(store),
        [
            "listeners",
            op @ ("retry" | "dismiss"),
            addr,
            key,
            name,
            which,
        ] => retry(addr, key, name, which, *op == "dismiss").await,
        ["workers", store] => workers(store),
        ["processes", "list", store] => processes_list(store),
        ["processes", "show", store, name] => processes_show(store, name, None),
        ["processes", "show", store, name, version] => processes_show(store, name, Some(version)),
        ["processes", "remove", addr, key, name] => processes_remove(addr, key, name).await,
        [
            "processes",
            action @ ("retry" | "skip" | "cancel"),
            addr,
            key,
            process,
            case,
            rest @ ..,
        ] => {
            let tenant = match rest {
                [] => Some(""),
                ["--tenant", tenant] => Some(*tenant),
                _ => None,
            };
            match tenant {
                Some(tenant) => processes_resolve(addr, key, process, case, tenant, action).await,
                None => {
                    eprintln!("{USAGE}");
                    return ExitCode::from(2);
                }
            }
        }
        ["processes", "cases", store, process, rest @ ..] => {
            let state = match rest {
                [] => Some(None),
                [
                    "--state",
                    s @ ("running" | "waiting" | "incident" | "ended"),
                ] => Some(Some(*s)),
                _ => None,
            };
            match state {
                Some(state) => processes_cases(store, process, state),
                None => {
                    eprintln!("{USAGE}");
                    return ExitCode::from(2);
                }
            }
        }
        ["processes", "case", store, process, case] => processes_case(store, process, case),
        ["services", store] => services(store),
        ["apply", addr, key, manifest, flags @ ..] if !manifest.starts_with("--") => {
            apply(addr, key, manifest, flags).await
        }
        ["workers", "remove", store, aggregate] => remove_worker(store, aggregate),
        [
            "submit",
            addr,
            key,
            tenant,
            domain,
            agg_type,
            agg_id,
            cmd_type,
            payload,
        ] => {
            let cmd = Command {
                deliver_at: 0,
                deliver_until: 0,
                command_id: random_id(),
                tenant_id: tenant.to_string(),
                domain: domain.to_string(),
                aggregate_type: agg_type.to_string(),
                aggregate_id: agg_id.to_string(),
                command_type: cmd_type.to_string(),
                payload: payload.as_bytes().to_vec(),
                client_sig: None,
                context: None,
                vault_refs: Vec::new(),
            };
            submit(addr, key, cmd).await
        }
        ["cloud", rest @ ..] => {
            let rest: Vec<String> = rest.iter().map(|a| (*a).to_owned()).collect();
            // It blocks on HTTP and waits for the browser: off the async workers.
            match tokio::task::spawn_blocking(move || kernable_kernel::cloud::run(&rest)).await {
                Ok(Ok(true)) => Ok(true),
                Ok(Ok(false)) => {
                    eprintln!("{}", kernable_kernel::cloud::USAGE);
                    return ExitCode::from(2);
                }
                Ok(Err(e)) => Err(e.into()),
                Err(e) => Err(e.to_string().into()),
            }
        }
        _ => {
            eprintln!("{USAGE}");
            return ExitCode::from(2);
        }
    };
    match outcome {
        Ok(true) => ExitCode::SUCCESS,
        Ok(false) => ExitCode::FAILURE,
        Err(e) => {
            eprintln!("error: {e}");
            ExitCode::FAILURE
        }
    }
}

async fn demo(ui: &str) -> Result<bool> {
    kernable_kernel::demo::run(ui)
        .await
        .map_err(|e| e.to_string())?;
    Ok(true)
}

/// `kernable start --dev`: creates what is missing of `root.key`, `instance.key`,
/// `app.key` and `app.grant` in the working directory, with a grant that lets `app` do everything.
/// Returns what it did, to show after the banner.
fn development_setup() -> Result<Vec<String>> {
    let mut notes = Vec::new();
    for name in ["root", "instance", "app"] {
        if !Path::new(&format!("{name}.key")).exists() {
            write_key(name)?;
            notes.push(format!("created {name}.key"));
        }
    }
    if !Path::new("app.grant").exists() {
        let root = signing::read_signing_key("root.key")?;
        let key_id = key_id_of("key", "app.pub")?;
        let all = vec![Permission {
            action: "*".into(),
            types: vec!["*".into()],
        }];
        let grant = signing::grant(&root, &key_id, all, "", now_ms());
        fs::write(
            "app.grant",
            format!("{}\n", hex::encode(grant.encode_to_vec())),
        )?;
        notes.push("created app.grant".into());
    }
    notes.push(
        "development mode: app.key may do everything. In production, start with --root only and \
         grant each service what it needs (kernable grant)."
            .into(),
    );
    Ok(notes)
}

fn start_help() -> String {
    let mut help = String::from(
        "kernable start flags (each also as an environment variable):\n  \
         --dev                      creates root.key, instance.key, app.key and app.grant\n                             \
         (app may do everything) if missing; trusts root.pub unless --root is given,\n                             \
         and serves the UI on 127.0.0.1:7234 unless --ui-listen is given\n",
    );
    for (flag, var, default, _) in config::FLAGS {
        let default = if default.is_empty() {
            String::new()
        } else {
            format!(" (default {default})")
        };
        help.push_str(&format!("  {flag:<26} {var}{default}\n"));
    }
    help
}

/// Runs the kernel; `dev_notes` is what `--dev` set up, if it was given.
async fn start(config: Config, dev_notes: Option<Vec<String>>) -> ExitCode {
    // KERNABLE_LOG sets the level filter (default `info`); KERNABLE_LOG_FORMAT=json logs JSON.
    let filter = EnvFilter::try_from_env("KERNABLE_LOG").unwrap_or_else(|_| EnvFilter::new("info"));
    let logs = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr);
    if std::env::var("KERNABLE_LOG_FORMAT").as_deref() == Ok("json") {
        logs.json().init();
    } else {
        // For a person at a terminal only; services and pipes get the log lines alone.
        if std::io::stderr().is_terminal() {
            let dir = std::env::current_dir()
                .map(|d| d.display().to_string())
                .unwrap_or_default();
            eprintln!("{}", banner(&config, dev_notes.is_some(), &dir));
        }
        logs.init();
    }
    for note in dev_notes.iter().flatten() {
        eprintln!("{note}");
    }
    // A standby follows until it is promoted, then runs as the kernel on what it holds.
    let ran = if config.replication.pair.is_some() {
        let leaving = leave_on_sigterm();
        match node::become_primary(config).await {
            Ok(primary) => {
                leaving.abort();
                run_kernel_on(primary.kernel, Some(primary.lease)).await
            }
            Err(e) => Err(e),
        }
    } else if config.replication.follow.is_some() {
        let leaving = leave_on_sigterm();
        match standby::run(config.clone()).await {
            Ok(()) => {
                leaving.abort();
                run_kernel(kernable_kernel::promoted(config)).await
            }
            Err(e) => Err(e),
        }
    } else {
        run_kernel(config).await
    };
    match ran {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            tracing::error!(error = %e, "kernel stopped");
            // At once: a deposed primary's writes that wait for a standby must never be told,
            // and the runtime would wait for their threads forever. Their clients see the
            // connection end and submit again on the new primary.
            std::process::exit(1)
        }
    }
}

/// The start banner: the name, the version and platform, and where the kernel keeps what.
fn banner(config: &Config, dev: bool, dir: &str) -> String {
    const LOGO: [&str; 3] = [
        r" _     _ _______ ______  __   _ _______ ______  _       _______",
        r" |____/  |______ |_____/ | \  | |_____| |_____] |       |______",
        r" |    \_ |______ |    \_ |  \_| |     | |_____] |_____  |______",
    ];
    // `sqlite:kernable.db` → `sqlite - kernable.db`, `memory:` → `memory`.
    let store = |s: &str| match s.split_once(':') {
        Some((kind, "")) => kind.to_owned(),
        Some((kind, place)) => format!("{kind} - {place}"),
        None => s.to_owned(),
    };
    let listen = if config.listen.starts_with("unix:") {
        format!("{} (Unix socket)", config.listen)
    } else if config.tls.is_some() {
        format!("{} (mutual TLS)", config.listen)
    } else {
        format!("{} (plain TCP, this machine only)", config.listen)
    };
    let roots = match config.roots.as_slice() {
        [one] => format!("root {}…", &one[..one.len().min(12)]),
        many => format!("{} roots", many.len()),
    };
    let rows = [
        ("Working Directory", dir.to_owned()),
        ("Listen", listen),
        ("Event Store", store(&config.store)),
        ("Command Store", store(&config.store)),
        ("Snapshot Store", store(&config.snapshots)),
        ("Data Store", store(&config.data)),
        ("Cache Store", store(&config.cache)),
        (
            "Vault",
            config
                .vault
                .as_ref()
                .map_or("disabled".into(), |v| store(&v.store)),
        ),
        (
            "Keys",
            format!("{roots} · kernel {}", config.kernel_key.display()),
        ),
        (
            "Metrics",
            config
                .metrics_listen
                .clone()
                .unwrap_or_else(|| "disabled".into()),
        ),
        (
            "UI",
            config
                .ui_listen
                .as_ref()
                .map_or("disabled".into(), |addr| format!("http://{addr}")),
        ),
        (
            "Durability",
            match config.durability {
                kernable_store::Durability::Full => "full (on the disk at every commit)",
                kernable_store::Durability::Normal => "normal (survives a crash, not a power loss)",
            }
            .into(),
        ),
        (
            "Mode",
            if dev {
                "development (--dev)"
            } else {
                "production"
            }
            .into(),
        ),
    ];
    let mut out = format!(
        "\n{}\n{}   » {}\n{}   » {} » {}\n\n",
        LOGO[0],
        LOGO[1],
        env!("CARGO_PKG_VERSION"),
        LOGO[2],
        std::env::consts::OS,
        std::env::consts::ARCH
    );
    for (name, value) in rows {
        out.push_str(&format!(" » {name:.<22} {value}\n"));
    }
    out
}

async fn run_kernel(config: Config) -> std::result::Result<(), BoxError> {
    tracing::info!(
        version = env!("CARGO_PKG_VERSION"),
        listen = %config.listen,
        tls = config.tls.is_some(),
        "kernel starting"
    );
    kernable_kernel::refuse_if_handed_over(&config)?;
    let kernel = Kernel::open(config)?;
    let keeper = kernable_kernel::switchover_keeper(&kernel);
    run_kernel_on(kernel, keeper).await
}

/// Serves `kernel` until a signal; with `lease`, also until it ends: a primary of a pair the
/// witness deposed, or one that handed its role over to its standby. SIGTERM stops a pair's
/// primary after it handed its role to its standby; SIGUSR1 (the node, when a new kernel
/// binary waits for the stores) lets the stores go without that.
async fn run_kernel_on(
    kernel: Arc<Kernel>,
    lease: Option<std::pin::Pin<Box<dyn Future<Output = BoxError> + Send>>>,
) -> std::result::Result<(), BoxError> {
    let mut lease = lease.unwrap_or_else(|| Box::pin(std::future::pending()));
    let mut server = tokio::spawn(serve(Arc::clone(&kernel)));
    let mut hangup = Hangup::new()?;
    // A stop that waits for the switchover to the standby first.
    let mut handing: Option<
        tokio::sync::oneshot::Receiver<
            std::result::Result<kernable_core::proto::SwitchoverResult, String>,
        >,
    > = None;
    loop {
        let stopping = handing.is_some();
        let handed = async {
            match handing.as_mut() {
                Some(rx) => rx
                    .await
                    .unwrap_or_else(|_| Err("the lease keeper ended".into())),
                None => std::future::pending().await,
            }
        };
        let signal = tokio::select! {
            result = &mut server => return result?.and_then(|()| kernel.shutdown()),
            why = &mut lease => {
                server.abort();
                let _ = kernel.shutdown();
                return if stopping { Ok(()) } else { Err(why) };
            }
            _ = hangup.recv() => {
                match kernel.reload() {
                    Ok(()) => tracing::info!("instance key read again"),
                    Err(e) => tracing::error!(error = %e, "reading the instance key failed; the previous key stays"),
                }
                continue;
            }
            result = handed => match result {
                // The lease keeper ends next, with the handover.
                Ok(r) => {
                    tracing::warn!(standby = %r.standby, record = r.seq, "stopping: the standby serves now");
                    continue;
                }
                Err(why) => {
                    tracing::warn!(%why, "stopping without handing over");
                    "SIGTERM"
                }
            },
            signal = shutdown_signal(), if !stopping => {
                let signal = signal?;
                if signal == "SIGTERM"
                    && let Some(rx) = kernable_kernel::node::hand_over_on_stop(&kernel)
                {
                    tracing::info!("shutting down: handing the primary role to the standby first");
                    handing = Some(rx);
                    continue;
                }
                signal
            }
        };
        // Workers and listeners stay connected, so running commands can finish and settle.
        tracing::info!(signal, "shutting down: finishing running requests");
        if !kernel.drain().await {
            tracing::warn!("drain timed out: unfinished commands run again after a restart");
        }
        server.abort();
        return kernel.shutdown();
    }
}

/// While the kernel follows a primary: SIGTERM tells the primary that it leaves, so a
/// pair's primary commits alone at once, and ends the process. SIGUSR1 (a new binary takes the
/// stores) still ends it at once: that standby is back within moments.
fn leave_on_sigterm() -> tokio::task::JoinHandle<()> {
    tokio::spawn(async {
        if terminate().await.is_ok() {
            tracing::info!("stopping: telling the primary that this standby leaves");
            standby::leave().await;
            std::process::exit(0);
        }
    })
}

/// SIGTERM. On Windows its counterparts: Ctrl+Break, the console closing, the system shutting
/// down (Windows ends the process a few seconds after the last two).
#[cfg(unix)]
async fn terminate() -> std::io::Result<()> {
    use tokio::signal::unix::{SignalKind, signal};
    signal(SignalKind::terminate())?.recv().await;
    Ok(())
}

#[cfg(windows)]
async fn terminate() -> std::io::Result<()> {
    use tokio::signal::windows::{ctrl_break, ctrl_close, ctrl_shutdown};
    let (mut brk, mut close, mut shutdown) = (ctrl_break()?, ctrl_close()?, ctrl_shutdown()?);
    tokio::select! {
        _ = brk.recv() => {}
        _ = close.recv() => {}
        _ = shutdown.recv() => {}
    }
    Ok(())
}

/// SIGINT, SIGTERM, or SIGUSR1 (let the stores go to a new kernel binary; Unix only).
async fn shutdown_signal() -> std::io::Result<&'static str> {
    #[cfg(unix)]
    let mut usr1 = {
        use tokio::signal::unix::{SignalKind, signal};
        signal(SignalKind::user_defined1())?
    };
    #[cfg(unix)]
    let handoff = usr1.recv();
    #[cfg(not(unix))]
    let handoff = std::future::pending::<Option<()>>();
    tokio::select! {
        _ = tokio::signal::ctrl_c() => Ok("SIGINT"),
        r = terminate() => r.map(|()| "SIGTERM"),
        _ = handoff => Ok("SIGUSR1"),
    }
}

/// SIGHUP. Windows has none: there the kernel reads its keys at start only.
#[cfg(unix)]
struct Hangup(tokio::signal::unix::Signal);

#[cfg(unix)]
impl Hangup {
    fn new() -> std::io::Result<Self> {
        use tokio::signal::unix::{SignalKind, signal};
        Ok(Hangup(signal(SignalKind::hangup())?))
    }

    async fn recv(&mut self) -> Option<()> {
        self.0.recv().await
    }
}

#[cfg(not(unix))]
struct Hangup;

#[cfg(not(unix))]
impl Hangup {
    fn new() -> std::io::Result<Self> {
        Ok(Hangup)
    }

    async fn recv(&mut self) -> Option<()> {
        std::future::pending().await
    }
}

/// Writes `witness.generation`: generation `generation` of the witness the kernels of a pair
/// reach at `address`, signed by the root key.
fn witness_generation(root: &str, generation: &str, address: &str) -> Result<bool> {
    let root = signing::read_signing_key(root)?;
    let generation: u64 = generation
        .parse()
        .ok()
        .filter(|g| *g > 0)
        .ok_or_else(|| format!("{generation}: a generation is a number from 1"))?;
    if address.trim().is_empty() || address.trim() != address {
        return Err("the witness's address, as the kernels name it in --witness".into());
    }
    let g = signing::witness_generation(&root, generation, address, now_ms());
    fs::write(
        "witness.generation",
        format!("{}\n", hex::encode(g.encode_to_vec())),
    )?;
    println!("{generation}");
    Ok(true)
}

/// Writes `<name>.grant` next to `<name>.pub`: the grant, signed by the root key, hex encoded.
fn grant(root: &str, key: &str, args: &[&str]) -> Result<bool> {
    let signer_path = root;
    let root = signing::read_signing_key(root)?;
    let key_id = key_id_of("key", key)?;
    let mut succeeds = String::new();
    let mut delegated = false;
    let mut permissions: Vec<Permission> = Vec::new();
    let mut rest = args.iter();
    while let Some(&arg) = rest.next() {
        if arg == "--succeeds" {
            succeeds = key_id_of("--succeeds", rest.next().ok_or("--succeeds needs a key")?)?;
            continue;
        }
        if arg == "--delegated" {
            delegated = true;
            continue;
        }
        let (action, types) = arg.split_once('=').unwrap_or(("*", arg));
        permissions.push(Permission {
            action: action.to_owned(),
            types: types.split(',').map(str::to_owned).collect(),
        });
    }
    let grant = match delegated {
        false => signing::grant(&root, &key_id, permissions, &succeeds, now_ms()),
        true => {
            if !succeeds.is_empty() {
                return Err("a delegated grant cannot succeed another key".into());
            }
            // The delegate's own grant, beside its key, goes along.
            let path = format!(
                "{}.grant",
                signer_path.strip_suffix(".key").unwrap_or(signer_path)
            );
            let issuer = fs::read_to_string(&path)
                .map_err(|e| format!("the delegate's grant {path}: {e}"))?;
            let issuer =
                kernable_core::proto::Grant::decode(hex::decode(issuer.trim())?.as_slice())?;
            if issuer.key_id != signing::key_id(&root.verifying_key()) {
                return Err(format!("{path} is not the grant of the signing key").into());
            }
            if let Some(p) = permissions
                .iter()
                .find(|p| !grants::delegable(&issuer).any(|a| a == p.action))
            {
                return Err(format!("{path} does not let the key grant {}", p.action).into());
            }
            signing::delegated_grant(&root, issuer, &key_id, permissions, now_ms())
        }
    };
    if let Some(reason) = grants::malformed(&grant) {
        return Err(reason.into());
    }
    let path = format!("{}.grant", key.strip_suffix(".pub").unwrap_or(key));
    fs::write(&path, format!("{}\n", hex::encode(grant.encode_to_vec())))?;
    for p in &grant.permissions {
        println!("{} {}", p.action, p.types.join(","));
    }
    if !succeeds.is_empty() {
        println!("succeeds {succeeds}");
    }
    println!("wrote {path}");
    Ok(true)
}

async fn revoke(addr: &str, root: &str, key: &str, since: &str) -> Result<bool> {
    let root = signing::read_signing_key(root)?;
    let key_id = key_id_of("key", key)?;
    let since = config::utc_ms(since)
        .ok_or_else(|| format!("{since} is not a UTC time like 2026-10-27T09:00:00Z"))?;
    let issued_at = now_ms();
    let request = RevokeRequest {
        root_sig: Some(signing::sign(
            &root,
            &signing::revoke_message(&key_id, since, issued_at),
        )),
        key_id: key_id.clone(),
        since,
        issued_at,
        protocol: kernable_core::PROTOCOL,
    };
    TrustServiceClient::new(connect(addr).await?)
        .max_decoding_message_size(MAX_MESSAGE_BYTES)
        .max_encoding_message_size(MAX_MESSAGE_BYTES)
        .revoke(request)
        .await?;
    println!("revoked {key_id}");
    Ok(true)
}

/// `kernable push-grant <addr> <name.grant>`: takes the grant into effect on a running kernel
/// at once, e.g. a delegate's narrower grant, which narrows what the delegate granted.
async fn push_grant(addr: &str, file: &str) -> Result<bool> {
    let text = std::fs::read_to_string(file).map_err(|e| format!("{file}: {e}"))?;
    let grant = kernable_core::proto::Grant::decode(hex::decode(text.trim())?.as_slice())
        .map_err(|e| format!("{file}: not a grant: {e}"))?;
    let key_id = grant.key_id.clone();
    TrustServiceClient::new(connect(addr).await?)
        .max_decoding_message_size(MAX_MESSAGE_BYTES)
        .max_encoding_message_size(MAX_MESSAGE_BYTES)
        .push_grant(PushGrantRequest {
            grant: Some(grant),
            protocol: kernable_core::PROTOCOL,
        })
        .await?;
    println!("pushed the grant of {key_id}");
    Ok(true)
}

/// `kernable witness --listen <addr> --root <root.pub>... --state <file> --generation <file>
/// [--lease-ms <ms>] [--tls-cert <pem> --tls-key <pem> --tls-client-ca <pem>]`.
async fn run_witness(flags: &[&str]) -> ExitCode {
    let parsed = (|| -> Result<witness::WitnessConfig> {
        let mut given: std::collections::HashMap<&str, Vec<String>> = Default::default();
        let mut rest = flags.iter();
        while let Some(&flag) = rest.next() {
            let known = [
                "--listen",
                "--root",
                "--state",
                "--lease-ms",
                "--tls-cert",
                "--tls-key",
                "--tls-client-ca",
                "--generation",
            ];
            if !known.contains(&flag) {
                return Err(format!("unknown flag {flag}").into());
            }
            let value = rest.next().ok_or(format!("{flag} needs a value"))?;
            given.entry(flag).or_default().push((*value).to_owned());
        }
        let one = |flag: &str| given.get(flag).and_then(|v| v.last().cloned());
        let roots = given
            .get("--root")
            .ok_or("no root key: pass --root <key ID or .pub file>")?
            .iter()
            .map(|r| key_id_of("--root", r))
            .collect::<Result<Vec<_>>>()?;
        let tls = match (one("--tls-cert"), one("--tls-key"), one("--tls-client-ca")) {
            (Some(cert), Some(key), Some(client_ca)) => Some(config::Tls {
                cert: cert.into(),
                key: key.into(),
                client_ca: client_ca.into(),
            }),
            (None, None, None) => None,
            _ => return Err("TLS needs --tls-cert, --tls-key and --tls-client-ca".into()),
        };
        Ok(witness::WitnessConfig {
            listen: one("--listen").unwrap_or_else(|| "127.0.0.1:7300".into()),
            roots,
            state: one("--state")
                .unwrap_or_else(|| "witness.state".into())
                .into(),
            lease_ms: match one("--lease-ms") {
                Some(ms) => ms
                    .parse()
                    .map_err(|_| format!("--lease-ms: {ms} is not a number"))?,
                None => witness::LEASE_MS,
            },
            tls,
            generation: one("--generation")
                .ok_or("no generation: pass --generation <file> (kernable witness generation <root.key> 1 <address> for a new pair)")?
                .into(),
        })
    })();
    let config = match parsed {
        Ok(config) => config,
        Err(e) => {
            eprintln!("error: {e}");
            return ExitCode::from(2);
        }
    };
    let filter = EnvFilter::try_from_env("KERNABLE_LOG").unwrap_or_else(|_| EnvFilter::new("info"));
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .init();
    tokio::select! {
        result = witness::run(config) => match result {
            Ok(()) => ExitCode::SUCCESS,
            Err(e) => {
                tracing::error!(error = %e, "witness stopped");
                ExitCode::FAILURE
            }
        },
        _ = shutdown_signal() => ExitCode::SUCCESS,
    }
}

/// Flags given as `--flag value`, each at most once, of the `known` ones; `--kernel-pub` may
/// repeat.
fn flag_values<'a>(flags: &[&'a str], known: &[&str]) -> Result<HashMap<&'a str, Vec<&'a str>>> {
    let mut values: HashMap<&str, Vec<&str>> = HashMap::new();
    let mut rest = flags.iter();
    while let Some(&flag) = rest.next() {
        if !known.contains(&flag) {
            return Err(format!("unknown flag {flag}").into());
        }
        let value = rest.next().ok_or_else(|| format!("{flag} needs a value"))?;
        let given = values.entry(flag).or_default();
        if !given.is_empty() && flag != "--kernel-pub" {
            return Err(format!("{flag} is given twice").into());
        }
        given.push(value);
    }
    Ok(values)
}

/// `kernable expose <socket>=<host:port>...`: each Unix socket passes its connections on to its
/// address, both ways, until stopped. A node runs it in an instance's pod, so that what reaches
/// the socket from outside (the ingress) reaches a service's port in the pod's own network.
#[cfg(not(unix))]
async fn expose(_pairs: &[&str]) -> ExitCode {
    eprintln!("error: `kernable expose` serves Unix sockets, for `kernable node`: Linux and macOS");
    ExitCode::from(2)
}

/// `kernable expose` (see above).
#[cfg(unix)]
async fn expose(pairs: &[&str]) -> ExitCode {
    use std::os::unix::fs::FileTypeExt;
    for pair in pairs {
        let Some((socket, to)) = pair.split_once('=') else {
            eprintln!("error: {pair}: <socket>=<host:port>");
            return ExitCode::from(2);
        };
        // A stale socket from an earlier run, but never any other file.
        if std::fs::metadata(socket).is_ok_and(|m| m.file_type().is_socket()) {
            let _ = std::fs::remove_file(socket);
        }
        let listener = match tokio::net::UnixListener::bind(socket) {
            Ok(listener) => listener,
            Err(e) => {
                eprintln!("error: {socket}: {e}");
                return ExitCode::FAILURE;
            }
        };
        if let Err(e) = kernable_kernel::socket_mode(socket) {
            eprintln!("error: {socket}: {e}");
            return ExitCode::FAILURE;
        }
        let to = to.to_owned();
        tokio::spawn(async move {
            loop {
                let mut inbound = match listener.accept().await {
                    Ok((inbound, _)) => inbound,
                    Err(e) => {
                        eprintln!("accepting on the socket failed: {e}");
                        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                        continue;
                    }
                };
                let to = to.clone();
                tokio::spawn(async move {
                    match tokio::net::TcpStream::connect(&to).await {
                        Ok(mut outbound) => {
                            let _ = outbound.set_nodelay(true);
                            let _ =
                                tokio::io::copy_bidirectional(&mut inbound, &mut outbound).await;
                        }
                        Err(e) => eprintln!("{to}: {e}"),
                    }
                });
            }
        });
    }
    eprintln!("exposing {}", pairs.join(" "));
    std::future::pending::<()>().await;
    ExitCode::SUCCESS
}

/// `kernable node join <url> <token> [<dir>] --root <root> [--ca <pem>]`: links the node in
/// `dir` to a control point, the project's root pinned.
#[cfg(not(unix))]
fn node_join(_url: &str, _token: &str, _rest: &[&str]) -> Result<bool> {
    Err("`kernable node` runs on Linux and macOS (on Windows: in WSL2)".into())
}

/// `kernable node join` (see above).
#[cfg(unix)]
fn node_join(url: &str, token: &str, rest: &[&str]) -> Result<bool> {
    let (mut dir, mut ca, mut roots) = (".", None, Vec::new());
    let mut it = rest.iter();
    while let Some(arg) = it.next() {
        match *arg {
            "--ca" => ca = Some(*it.next().ok_or("--ca needs a file")?),
            "--root" => {
                let root = it.next().ok_or("--root needs a .pub file or a key ID")?;
                for r in root.split(',').map(str::trim).filter(|r| !r.is_empty()) {
                    roots.push(key_id_of("--root", r)?);
                }
            }
            flag if flag.starts_with("--") => return Err(format!("unknown flag {flag}").into()),
            d => dir = d,
        }
    }
    let (node, key) =
        kernable_kernel::managed::join(url, token, Path::new(dir), ca.map(Path::new), &roots)
            .map_err(boxed)?;
    println!(
        "joined as {node} with the instance key {key} (compare it in the console)\n\
         {dir}/managed.toml written, the root {} pinned; kernable node takes its settings, and \
         the grants and approvals the root signed, from {url} from now on",
        roots.join(", ")
    );
    Ok(true)
}

/// `kernable node <project.toml>`: runs one node of a project until stopped.
async fn run_node(project: &str) -> ExitCode {
    let filter = EnvFilter::try_from_env("KERNABLE_LOG").unwrap_or_else(|_| EnvFilter::new("info"));
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .init();
    #[cfg(unix)]
    let result = kernable_kernel::supervisor::run(Path::new(project)).await;
    #[cfg(not(unix))]
    let result: std::result::Result<(), String> = {
        let _ = project;
        Err("`kernable node` runs on Linux and macOS (on Windows: in WSL2)".into())
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("error: {e}");
            ExitCode::from(2)
        }
    }
}

/// `kernable backup key <file>`.
fn backup_key(file: &str) -> Result<bool> {
    backup::crypt::BackupKey::create(Path::new(file)).map_err(boxed)?;
    let key = backup::crypt::BackupKey::read(Path::new(file)).map_err(boxed)?;
    println!("wrote the backup key {} to {file}", key.id());
    Ok(true)
}

/// The backup target `to`, its requests presigned by the signer `--signer` (or
/// `KERNABLE_S3_SIGNER`) names, if one does: asked with `--signer-key` (or
/// `KERNABLE_S3_SIGNER_KEY`), else with `default_key`.
fn backup_target(
    to: &str,
    values: &HashMap<&str, Vec<&str>>,
    default_key: Option<&str>,
) -> Result<Box<dyn backup::target::Target>> {
    let env = |name: &str| std::env::var(name).ok().filter(|v| !v.is_empty());
    let one = |flag: &str| {
        values
            .get(flag)
            .and_then(|v| v.first())
            .map(|v| v.to_string())
    };
    let signer = match one("--signer").or_else(|| env("KERNABLE_S3_SIGNER")) {
        None => None,
        Some(url) => {
            let key_path = one("--signer-key")
                .or_else(|| env("KERNABLE_S3_SIGNER_KEY"))
                .or(default_key.map(str::to_owned))
                .ok_or("a signer needs a key to ask it with: --signer-key <file>")?;
            let key = signing::read_signing_key(&key_path)
                .map_err(|e| format!("--signer-key {key_path}: {e}"))?;
            Some(backup::target::Signer::new(&url, key).map_err(boxed)?)
        }
    };
    backup::target::open(to, signer).map_err(boxed)
}

/// `kernable backup check <target> --backup-key <file>`.
fn backup_check(to: &str, flags: &[&str]) -> Result<bool> {
    let values = flag_values(flags, &["--backup-key", "--signer", "--signer-key"])?;
    let key = values
        .get("--backup-key")
        .and_then(|v| v.first())
        .ok_or("--backup-key is missing")?;
    let crypt = backup::crypt::BackupKey::read(Path::new(key)).map_err(boxed)?;
    let target = backup_target(to, &values, None)?;
    let started = std::time::Instant::now();
    match backup::check(target.as_ref(), &crypt) {
        Ok(c) => {
            println!(
                "generation {}: base at record {} ({} records), {} segments to record {}, {} bytes, \
                 the newest taken {} s ago; read in {:.1} s",
                c.generation,
                c.base,
                c.image_records,
                c.segments,
                c.record,
                c.bytes,
                (std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map_or(0, |d| d.as_millis() as i64)
                    - c.taken_at)
                    / 1000,
                started.elapsed().as_secs_f64()
            );
            println!("OK");
            Ok(true)
        }
        Err(e) => {
            println!("the backup does not check out: {e}");
            Ok(false)
        }
    }
}

/// `kernable backup list <target> --backup-key <file>`.
fn backup_list(to: &str, flags: &[&str]) -> Result<bool> {
    let values = flag_values(flags, &["--backup-key", "--signer", "--signer-key"])?;
    let key = values
        .get("--backup-key")
        .and_then(|v| v.first())
        .ok_or("--backup-key is missing")?;
    let crypt = backup::crypt::BackupKey::read(Path::new(key)).map_err(boxed)?;
    let target = backup_target(to, &values, None)?;
    let gens = backup::generations(target.as_ref(), &crypt).map_err(boxed)?;
    if gens.is_empty() {
        println!("no generations in {}", target.describe());
    }
    for g in gens {
        match &g.base {
            Some(b) => {
                let reach = g.segments.last().map_or(b.seq, |s| s.last);
                println!(
                    "{}  base at record {} ({}, {} records, {} vault values, {} files), {} segments up to record {}{}",
                    g.name,
                    b.seq,
                    config::utc(b.created_at),
                    b.records,
                    b.vault_values,
                    b.files,
                    g.segments.len(),
                    reach,
                    match b.vault_key.as_str() {
                        "" => String::new(),
                        k => format!(", vault key {k}"),
                    }
                );
            }
            None => println!(
                "{}  unfinished: its base was not written to the end",
                g.name
            ),
        }
    }
    Ok(true)
}

/// `kernable relay --dir <dir> --allow-push <key.pub>,... --allow-read <key.pub>,...`: serves
/// copies until stopped.
async fn run_relay(flags: &[&str]) -> ExitCode {
    let parsed = (|| -> Result<relay::RelayConfig> {
        let values = flag_values(
            flags,
            &[
                "--listen",
                "--dir",
                "--allow-push",
                "--allow-read",
                "--access",
                "--tls-cert",
                "--tls-key",
                "--tls-client-ca",
                "--compact-at",
            ],
        )?;
        let one = |flag: &str| values.get(flag).and_then(|v| v.last().copied());
        let compact_at = match one("--compact-at") {
            None => Some(relay::COMPACT_AT),
            Some("off") => None,
            Some(n) => Some(
                n.parse::<u64>()
                    .ok()
                    .filter(|n| *n > 0)
                    .ok_or("--compact-at takes a number of bytes (at least 1) or off")?,
            ),
        };
        let access = one("--access").map(std::path::PathBuf::from);
        if let Some(a) = &access {
            relay::Access::read(a).map_err(boxed)?;
        }
        let keys = |flag: &str| -> Result<Vec<String>> {
            one(flag)
                .into_iter()
                .flat_map(|list| list.split(','))
                .filter(|p| !p.is_empty())
                .map(|p| key_id_of(flag, p))
                .collect()
        };
        let (pushers, readers) = (keys("--allow-push")?, keys("--allow-read")?);
        if access.is_none() && pushers.is_empty() {
            return Err("no pusher: pass --allow-push <key.pub>[,<key.pub>] (or --access)".into());
        }
        let tls = match (one("--tls-cert"), one("--tls-key"), one("--tls-client-ca")) {
            (Some(cert), Some(key), client_ca) => Some(relay::RelayTls {
                cert: cert.into(),
                key: key.into(),
                client_ca: client_ca.map(Into::into),
            }),
            (None, None, None) => None,
            _ => {
                return Err(
                    "TLS needs --tls-cert and --tls-key (and --tls-client-ca for mutual TLS)"
                        .into(),
                );
            }
        };
        Ok(relay::RelayConfig {
            listen: one("--listen").unwrap_or("127.0.0.1:7400").to_owned(),
            dir: one("--dir").ok_or("--dir is missing")?.into(),
            readers,
            pushers,
            access,
            tls,
            compact_at,
        })
    })();
    let config = match parsed {
        Ok(config) => config,
        Err(e) => {
            eprintln!("error: {e}");
            return ExitCode::from(2);
        }
    };
    let filter = EnvFilter::try_from_env("KERNABLE_LOG").unwrap_or_else(|_| EnvFilter::new("info"));
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .init();
    tokio::select! {
        result = relay::run(config) => match result {
            Ok(()) => ExitCode::SUCCESS,
            Err(e) => {
                tracing::error!(error = %e, "the relay stopped");
                ExitCode::FAILURE
            }
        },
        _ = shutdown_signal() => ExitCode::SUCCESS,
    }
}

/// `kernable push --follow <addr> --instance-key <key> --to <relay> --copy <name>`: pushes until
/// stopped.
async fn run_push(flags: &[&str]) -> ExitCode {
    let parse = || -> Result<push::Pusher> {
        let values = flag_values(
            flags,
            &[
                "--follow",
                "--instance-key",
                "--to",
                "--copy",
                "--copy-key",
                "--start-anew",
                "--root",
            ],
        )?;
        let one = |flag: &str| values.get(flag).and_then(|v| v.last().copied());
        let need = |flag: &str| one(flag).ok_or_else(|| format!("{flag} is missing"));
        // The roots whose grants (`copy=<copy>`) let a new instance have the copy key.
        let roots = values
            .get("--root")
            .into_iter()
            .flatten()
            .flat_map(|v| v.split(','))
            .map(str::trim)
            .filter(|r| !r.is_empty())
            .map(|r| key_id_of("--root", r))
            .collect::<Result<Vec<_>>>()?;
        let copy_key_path = need("--copy-key")?;
        let key_path = need("--instance-key")?;
        let key = signing::read_signing_key(key_path)
            .map_err(|e| format!("--instance-key {key_path}: {e}"))?;
        let follow: Vec<String> = need("--follow")?
            .split(',')
            .map(str::trim)
            .filter(|a| !a.is_empty())
            .map(str::to_owned)
            .collect();
        if follow.is_empty() {
            return Err("--follow needs an address".into());
        }
        let grant_file = Path::new(key_path).with_extension("grant");
        fs::metadata(&grant_file)
            .map_err(|e| format!("the pusher's grant {}: {e}", grant_file.display()))?;
        Ok(push::Pusher {
            follow,
            key,
            grant_file,
            relay: need("--to")?.to_owned(),
            copy: need("--copy")?.to_owned(),
            copy_key: kernable_kernel::seal::CopyKey::read(Path::new(copy_key_path))
                .map_err(boxed)?,
            trust: push::Trust::load(roots, Some(format!("{copy_key_path}.revoked").into()))
                .map_err(boxed)?,
            pushed: Some(format!("{copy_key_path}.pushed").into()),
            start_anew: one("--start-anew")
                .map(|v| {
                    v.parse::<u64>()
                        .map_err(|_| format!("--start-anew {v}: the copy's position, a number"))
                })
                .transpose()?,
            copy_key_file: Some(copy_key_path.into()),
            compact_spool: Some(format!("{copy_key_path}.compact").into()),
        })
    };
    let mut pusher = match parse() {
        Ok(p) => p,
        Err(e) => {
            eprintln!("error: {e}");
            return ExitCode::from(2);
        }
    };
    let filter = EnvFilter::try_from_env("KERNABLE_LOG").unwrap_or_else(|_| EnvFilter::new("info"));
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .init();
    let mut stop = std::pin::pin!(shutdown_signal());
    loop {
        tokio::select! {
            result = push::run(pusher) => match result {
                Ok(()) => return ExitCode::SUCCESS,
                // A rotated copy key: the pusher starts again with it.
                Err(e) if e.downcast_ref::<push::KeyChanged>().is_some() => {
                    pusher = match parse() {
                        Ok(p) => p,
                        Err(e) => {
                            tracing::error!(error = %e, "the pusher stopped");
                            return ExitCode::FAILURE;
                        }
                    };
                }
                Err(e) => {
                    tracing::error!(error = %e, "the pusher stopped");
                    return ExitCode::FAILURE;
                }
            },
            _ = &mut stop => return ExitCode::SUCCESS,
        }
    }
}

/// `kernable approve <root.key> <copy> <instance.pub|ID> [--out <file>]`: the root key's
/// approval of a kernel key to write a copy's partition, for `kernable start --approval`.
fn approve(root_key: &str, copy: &str, kernel: &str, out: Option<&str>) -> Result<bool> {
    let key = signing::read_signing_key(root_key).map_err(|e| format!("{root_key}: {e}"))?;
    let kernel_key_id = key_id_of("kernel key", kernel)?;
    let issued_at = now_ms();
    let approval = kernable_core::proto::WriterApproval {
        copy: copy.to_owned(),
        kernel_key_id: kernel_key_id.clone(),
        issued_at,
        root_sig: Some(signing::sign(
            &key,
            &signing::writer_approval_message(copy, &kernel_key_id, issued_at),
        )),
    };
    let out = out.map_or_else(|| format!("{copy}.approval"), str::to_owned);
    fs::write(&out, format!("{}\n", hex::encode(approval.encode_to_vec())))?;
    println!(
        "wrote to {out}: the root key {} lets the kernel key {kernel_key_id} write {copy}",
        signing::key_id(&key.verifying_key())
    );
    Ok(true)
}

/// `kernable relay rotate <file>`: the copy key in `file` replaced by a new one; the old one kept
/// beside it as `<file>.<its ID>.old`.
fn relay_rotate(file: &str) -> Result<bool> {
    let path = Path::new(file);
    let old = kernable_kernel::seal::CopyKey::read(path).map_err(boxed)?;
    let aside = format!("{file}.{}.old", old.id());
    fs::rename(path, &aside).map_err(|e| format!("{file}: {e}"))?;
    kernable_kernel::seal::CopyKey::create(path).map_err(boxed)?;
    let new = kernable_kernel::seal::CopyKey::read(path).map_err(boxed)?;
    println!(
        "the copy key {} replaces {} (kept as {aside}): the pusher pushes with it within seconds and \
         the copy begins anew under it; readers granted copy=<copy> are handed it, others need it \
         by hand",
        new.id(),
        old.id()
    );
    Ok(true)
}

/// `kernable relay key <file>`: a new copy key.
fn relay_key(file: &str) -> Result<bool> {
    kernable_kernel::seal::CopyKey::create(Path::new(file)).map_err(boxed)?;
    let key = kernable_kernel::seal::CopyKey::read(Path::new(file)).map_err(boxed)?;
    println!("wrote the copy key {} to {file}", key.id());
    Ok(true)
}

/// `kernable backup --follow ...`: runs the backup follower until stopped.
async fn run_backup(flags: &[&str]) -> ExitCode {
    let parsed = (|| -> Result<backup::Follower> {
        let values = flag_values(
            flags,
            &[
                "--follow",
                "--key",
                "--to",
                "--backup-key",
                "--segment-seconds",
                "--base-hours",
                "--keep",
                "--check-hours",
                "--status-file",
                "--signer",
                "--signer-key",
            ],
        )?;
        let one = |flag: &str| values.get(flag).and_then(|v| v.first().copied());
        let need = |flag: &str| one(flag).ok_or_else(|| format!("{flag} is missing"));
        let number = |flag: &str, default: u64| -> Result<u64> {
            match one(flag) {
                None => Ok(default),
                Some(v) => match v.parse::<u64>() {
                    Ok(n) if n > 0 => Ok(n),
                    _ => Err(format!("{flag}: {v} is not a positive number").into()),
                },
            }
        };
        let key_path = need("--key")?;
        let key =
            signing::read_signing_key(key_path).map_err(|e| format!("--key {key_path}: {e}"))?;
        let grant_path = Path::new(key_path).with_extension("grant");
        let grant = fs::read_to_string(&grant_path)
            .map_err(|e| format!("the backup key's grant {}: {e}", grant_path.display()))?
            .trim()
            .to_owned();
        let addrs: Vec<String> = need("--follow")?
            .split(',')
            .map(str::trim)
            .filter(|a| !a.is_empty())
            .map(str::to_owned)
            .collect();
        if addrs.is_empty() {
            return Err("--follow needs an address".into());
        }
        Ok(backup::Follower {
            addrs,
            key,
            grant,
            grant_file: Some(grant_path.clone()),
            target: Arc::from(backup_target(need("--to")?, &values, Some(key_path))?),
            crypt: Arc::new(
                backup::crypt::BackupKey::read(Path::new(need("--backup-key")?)).map_err(boxed)?,
            ),
            segment_every: Duration::from_secs(number("--segment-seconds", 5)?),
            base_every: Duration::from_secs(number("--base-hours", 24)? * 3600),
            keep: number("--keep", 7)? as usize,
            check_every: match one("--check-hours") {
                None => None,
                Some(_) => Some(Duration::from_secs(number("--check-hours", 24)? * 3600)),
            },
            status_file: one("--status-file").map(std::path::PathBuf::from),
        })
    })();
    let follower = match parsed {
        Ok(f) => f,
        Err(e) => {
            eprintln!("error: {e}");
            return ExitCode::from(2);
        }
    };
    let filter = EnvFilter::try_from_env("KERNABLE_LOG").unwrap_or_else(|_| EnvFilter::new("info"));
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .init();
    tokio::select! {
        result = backup::run(follower) => match result {
            Ok(()) => ExitCode::SUCCESS,
            Err(e) => {
                tracing::error!(error = %e, "the backup follower stopped");
                ExitCode::FAILURE
            }
        },
        _ = shutdown_signal() => ExitCode::SUCCESS,
    }
}

/// `kernable backup signer --listen <addr> --to s3://<bucket>/<prefix> --allow <key.pub>,...`:
/// the reference signer, signing with the credentials of the environment until stopped.
async fn backup_signer(flags: &[&str]) -> ExitCode {
    let parsed = (|| -> Result<(String, backup::signer::Reference)> {
        let values = flag_values(flags, &["--listen", "--to", "--allow", "--expires-seconds"])?;
        let one = |flag: &str| values.get(flag).and_then(|v| v.first().copied());
        let need = |flag: &str| one(flag).ok_or_else(|| format!("{flag} is missing"));
        let mut allowed = Vec::new();
        for path in need("--allow")?.split(',').filter(|p| !p.is_empty()) {
            let key =
                signing::read_verifying_key(path).map_err(|e| format!("--allow {path}: {e}"))?;
            allowed.push(signing::key_id(&key));
        }
        let expires = match one("--expires-seconds") {
            None => 300,
            Some(v) => v
                .parse::<u64>()
                .ok()
                .filter(|n| (1..=7 * 86_400).contains(n))
                .ok_or_else(|| format!("--expires-seconds {v}: 1 to 604800"))?,
        };
        let keys = backup::target::Keys::from_env().map_err(boxed)?;
        let reference = backup::signer::Reference::new(
            keys,
            need("--to")?,
            allowed,
            Duration::from_secs(expires),
        )
        .map_err(boxed)?;
        Ok((need("--listen")?.to_owned(), reference))
    })();
    let (listen, reference) = match parsed {
        Ok(p) => p,
        Err(e) => {
            eprintln!("error: {e}");
            return ExitCode::from(2);
        }
    };
    let filter = EnvFilter::try_from_env("KERNABLE_LOG").unwrap_or_else(|_| EnvFilter::new("info"));
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .init();
    let listener = match tokio::net::TcpListener::bind(&listen).await {
        Ok(l) => l,
        Err(e) => {
            tracing::error!(listen, error = %e, "the backup signer cannot listen");
            return ExitCode::FAILURE;
        }
    };
    tracing::info!(listen, "the backup signer signs");
    tokio::select! {
        result = Arc::new(reference).serve(listener) => {
            if let Err(e) = result {
                tracing::error!(error = %e, "the backup signer stopped");
            }
            ExitCode::FAILURE
        }
        _ = shutdown_signal() => ExitCode::SUCCESS,
    }
}

/// `--at` / `--at-record` of `restore` and `backup plan`.
fn until_of(values: &HashMap<&str, Vec<&str>>) -> Result<backup::Until> {
    let one = |flag: &str| values.get(flag).and_then(|v| v.first().copied());
    Ok(match (one("--at"), one("--at-record")) {
        (Some(_), Some(_)) => return Err("give --at or --at-record, not both".into()),
        (Some(at), None) => backup::Until::Time(
            config::utc_ms(at)
                .ok_or_else(|| format!("--at {at}: not a UTC time like 2026-11-04T13:40:00Z"))?,
        ),
        (None, Some(n)) => backup::Until::Record(
            n.parse()
                .map_err(|_| format!("--at-record {n}: not a number"))?,
        ),
        (None, None) => backup::Until::End,
    })
}

/// The point `until` names, for people and for the list of erasures.
fn point_of(until: backup::Until) -> String {
    match until {
        backup::Until::End => "the end".into(),
        backup::Until::Record(n) => format!("record {n}"),
        backup::Until::Time(t) => config::utc(t),
    }
}

/// Prints the erasures a restore to `point` leaves out.
fn print_erasures(point: &str, plan: &backup::Plan) {
    if let Some(note) = &plan.note {
        println!("note: {note}");
    }
    if plan.erasures.is_empty() {
        return;
    }
    println!(
        "{} erasure{} since {point}, in the backup after the point:",
        plan.erasures.len(),
        if plan.erasures.len() == 1 { "" } else { "s" }
    );
    for e in &plan.erasures {
        println!("  {}", e.line());
    }
}

/// `kernable backup plan <target> --backup-key <file> [--at <time> | --at-record <n>]
/// [--json <file>]`: what a restore to the point uses, and the erasures after it.
fn backup_plan(to: &str, flags: &[&str]) -> Result<bool> {
    let values = flag_values(
        flags,
        &[
            "--backup-key",
            "--at",
            "--at-record",
            "--json",
            "--signer",
            "--signer-key",
        ],
    )?;
    let one = |flag: &str| values.get(flag).and_then(|v| v.first().copied());
    let until = until_of(&values)?;
    let key = one("--backup-key").ok_or("--backup-key is missing")?;
    let crypt = backup::crypt::BackupKey::read(Path::new(key)).map_err(boxed)?;
    let target = backup_target(to, &values, None)?;
    let plan = backup::plan(target.as_ref(), &crypt, until).map_err(boxed)?;
    let point = point_of(until);
    println!(
        "a restore to {point} builds from generation {}{}",
        plan.generation,
        match plan.vault_key.as_str() {
            "" => String::new(),
            k => format!(", its vault values sealed with vault key {k}"),
        }
    );
    print_erasures(&point, &plan);
    if let Some(file) = one("--json") {
        fs::write(file, backup::plan_json(&point, &plan))?;
    }
    Ok(true)
}

/// `kernable restore <target> [flags]`: lists the erasures after the point and asks whether to
/// apply them again, fills new, empty stores, then checks the store.
fn restore(from: &str, flags: &[&str]) -> Result<ExitCode> {
    let (mask, flags) = mask_flags(flags, "--with-files")?;
    let flags = flags.as_slice();
    // Every other flag takes a value: the backup's go here, the stores' to StoreFlags.
    const MINE: [&str; 6] = [
        "--backup-key",
        "--at",
        "--at-record",
        "--reapply-erasures",
        "--signer",
        "--signer-key",
    ];
    let (mut mine, mut rest) = (Vec::new(), Vec::new());
    for pair in flags.chunks(2) {
        match MINE.contains(&pair[0]) {
            true => mine.extend_from_slice(pair),
            false => rest.extend_from_slice(pair),
        }
    }
    let values = flag_values(&mine, &MINE)?;
    let one = |flag: &str| values.get(flag).and_then(|v| v.first().copied());
    let until = until_of(&values)?;
    let key = one("--backup-key").ok_or("--backup-key is missing")?;
    let crypt = backup::crypt::BackupKey::read(Path::new(key)).map_err(boxed)?;
    let target = backup_target(from, &values, None)?;
    let flags = StoreFlags::parse(&rest, true)?;
    if let Some(mask) = mask {
        return restore_masked(from, target.as_ref(), &crypt, until, &flags, mask);
    }
    // Before anything is written: the erasures the point leaves out. The restore is exact by
    // default (before an erasing event, nothing was erased); the operator may apply them again.
    let point = point_of(until);
    let plan = backup::plan(target.as_ref(), &crypt, until).map_err(boxed)?;
    print_erasures(&point, &plan);
    let reapply = match (plan.erasures.is_empty(), one("--reapply-erasures")) {
        (true, _) => None,
        (false, Some(file)) => Some(file.to_owned()),
        (false, None) if io::stdin().is_terminal() => {
            print!(
                "The restore brings the values they erased back. Apply them again once the \
                 kernel runs? [y/N] "
            );
            io::stdout().flush()?;
            let mut answer = String::new();
            io::stdin().read_line(&mut answer)?;
            matches!(answer.trim(), "y" | "Y" | "yes").then(|| "erasures.json".to_owned())
        }
        (false, None) => None,
    };
    if !plan.erasures.is_empty() && reapply.is_none() {
        eprintln!(
            "warning: restored as it was at {point}: the {} erasure{} above did not happen yet \
             there, and the values they erased are back. To apply them again, restore with \
             --reapply-erasures <file>",
            plan.erasures.len(),
            if plan.erasures.len() == 1 { "" } else { "s" }
        );
    }
    let stores = standby::Stores {
        // Nothing serves from it until it is filled: one flush at the end (`sync`), not one
        // per batch.
        store: kernable_store::open_with(&flags.store, kernable_store::Durability::Normal)?,
        vault: flags.open_vault()?,
        data: kernable_store::data::open(&flags.data)?,
        snapshots: kernable_store::snapshots::open("memory:")?,
    };
    let kernel_keys = flags
        .kernel_pubs
        .iter()
        .map(|k| key_id_of("--kernel-pub", k))
        .collect::<Result<Vec<_>>>()?;
    let restored =
        backup::restore(target.as_ref(), &crypt, &stores, until, &kernel_keys).map_err(boxed)?;
    println!(
        "restored generation {}: base at record {}, up to record {} (taken {})",
        restored.generation,
        restored.base,
        restored.record,
        config::utc(restored.taken_at)
    );
    if let Some(short) = &restored.short {
        println!("note: {short}");
    }
    if kernel_keys.is_empty() && !restored.kernel_keys.is_empty() {
        println!(
            "checked with the kernel keys the backup names: {}; compare them with the source's \
             kernel .pub files, or name those with --kernel-pub",
            restored.kernel_keys.join(", ")
        );
    }
    if let Some(file) = &reapply {
        // Its owner only: it names the erased subjects.
        let mut options = fs::OpenOptions::new();
        options.write(true).create(true).truncate(true);
        #[cfg(unix)]
        std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
        options
            .open(file)?
            .write_all(backup::plan_json(&point, &plan).as_bytes())?;
        let types: std::collections::BTreeSet<String> = plan
            .erasures
            .iter()
            .filter_map(|e| e.command.as_ref())
            .map(|c| format!("{}.{}", c.domain, c.command_type))
            .collect();
        println!(
            "the erasures to apply again are in {file}. Start the kernel, then: kernable erasures \
             apply <addr> <key> {file}, with a key granted submit for {}: each erasing command is \
             submitted again, and its events erase as they did",
            types.into_iter().collect::<Vec<_>>().join(", ")
        );
    }
    let report = stores.store.verify(&restored.kernel_keys)?;
    Ok(report_verify(&report))
}

/// `kernable restore <target> --mask-vault`: a masked copy (a preview) from a backup.
fn restore_masked(
    from: &str,
    target: &dyn backup::target::Target,
    crypt: &backup::crypt::BackupKey,
    until: backup::Until,
    flags: &StoreFlags,
    mask: kernable_kernel::copy::Mask,
) -> Result<ExitCode> {
    let store = kernable_store::open_with(&flags.store, kernable_store::Durability::Normal)?;
    if !export::empty(store.as_ref()).map_err(boxed)? {
        return Err("the store holds data already: restore into new, empty stores".into());
    }
    let vault = masked_vault(flags)?;
    let stores = standby::Stores {
        store,
        // The backup's vault values stay out; the copy's own vault is apart.
        vault: None,
        data: kernable_store::data::open(&flags.data)?,
        snapshots: kernable_store::snapshots::open("memory:")?,
    };
    let kernel_keys = flags
        .kernel_pubs
        .iter()
        .map(|k| key_id_of("--kernel-pub", k))
        .collect::<Result<Vec<_>>>()?;
    let restored = backup::restore_masked(target, crypt, &stores, until, &kernel_keys, Some(mask))
        .map_err(boxed)?;
    println!(
        "restored generation {} as a masked copy: base at record {}, up to record {} (taken {})",
        restored.generation,
        restored.base,
        restored.record,
        config::utc(restored.taken_at)
    );
    if let Some(short) = &restored.short {
        println!("note: {short}");
    }
    let source = format!(
        "backup {from}, generation {}, record {}",
        restored.generation, restored.record
    );
    masked_done(
        stores.store.as_ref(),
        &vault,
        &source,
        flags,
        &restored.kernel_keys,
    )?;
    let report = stores.store.verify(&restored.kernel_keys)?;
    Ok(report_verify(&report))
}

/// Takes `--mask-vault` and `with_files` (flags without a value) out of `flags`.
fn mask_flags<'a>(
    flags: &[&'a str],
    with_files: &str,
) -> Result<(Option<kernable_kernel::copy::Mask>, Vec<&'a str>)> {
    let masked = flags.contains(&"--mask-vault");
    let files = flags.contains(&with_files);
    if files && !masked {
        return Err(format!("{with_files} goes with --mask-vault").into());
    }
    let rest = flags
        .iter()
        .copied()
        .filter(|f| *f != "--mask-vault" && *f != with_files)
        .collect();
    Ok((
        masked.then_some(kernable_kernel::copy::Mask { with_files: files }),
        rest,
    ))
}

/// The copy's own vault: a new instance key at `--instance-key`, whose vault key it is, and a
/// new, empty vault at `--vault-store`.
fn masked_vault(flags: &StoreFlags) -> Result<kernable_store::vault::Vault> {
    let need = "--mask-vault needs --instance-key <new file>: the copy's own key, which the copy \
                makes; its vault key is derived from it";
    let vault = flags.vault.as_ref().ok_or(need)?;
    if !vault.derived {
        return Err(need.into());
    }
    kernable_kernel::copy::new_vault(&vault.store, &vault.key).map_err(boxed)
}

/// Marks the copy and says how to start it.
fn masked_done(
    store: &dyn kernable_store::Store,
    vault: &kernable_store::vault::Vault,
    source: &str,
    flags: &StoreFlags,
    kernel_keys: &[String],
) -> Result<()> {
    let mark = kernable_kernel::copy::mark(store, vault, source, kernel_keys).map_err(boxed)?;
    let VaultFlags {
        store: vault_store,
        key: instance_key,
        ..
    } = flags.vault.clone().unwrap_or_default();
    println!(
        "masked copy of {}: no vault value of the source, so its personal values read as null. \
         Its own instance key is {instance_key} (its vault key's ID {}); start it alone with \
         --store {} --vault-store {vault_store} --instance-key {instance_key} and a new snapshot \
         store",
        kernable_kernel::copy::describe(&mark),
        mark.vault_key,
        flags.store,
    );
    Ok(())
}

/// `kernable copy <source store> --mask-vault [flags]`: a masked copy of a store on this
/// machine, read in one view, without an export file.
fn copy_store(from: &str, flags: &[&str]) -> Result<ExitCode> {
    let (mask, flags) = mask_flags(flags, "--with-files")?;
    let mut mask = mask.ok_or(
        "kernable copy makes masked copies only: add --mask-vault (a full copy is kernable export \
         and import)",
    )?;
    if flags.contains(&"--with-files") {
        return Err("kernable copy takes --files-from <data store>".into());
    }
    let (mut files_from, mut rest) = (None, Vec::new());
    let mut it = flags.iter();
    while let Some(flag) = it.next() {
        match *flag {
            "--files-from" => {
                files_from = Some(*it.next().ok_or("--files-from needs a value")?);
            }
            other => {
                rest.push(other);
                if let Some(v) = it.next() {
                    rest.push(v);
                }
            }
        }
    }
    mask.with_files = files_from.is_some();
    let flags = StoreFlags::parse(&rest, true)?;
    let source = kernable_store::open_read_only(from)?;
    let store = kernable_store::open(&flags.store)?;
    if !export::empty(store.as_ref()).map_err(boxed)? {
        return Err("the store holds data already: copy into new, empty stores".into());
    }
    let vault = masked_vault(&flags)?;
    let source_data = kernable_store::data::open(files_from.unwrap_or("memory:"))?;
    let data = kernable_store::data::open(&flags.data)?;
    let target = export::Target {
        store: store.as_ref(),
        vault: None,
        data: data.as_ref(),
        mask: Some(mask),
    };
    let mut end = None;
    export::produce(
        &export::Source {
            store: source.as_ref(),
            vault: None,
            data: source_data.as_ref(),
            partition: "",
            masked: true,
        },
        &mut |frame| match frame.frame {
            Some(kernable_core::proto::export_frame::Frame::Batch(batch)) => {
                export::apply(&target, batch)
            }
            Some(kernable_core::proto::export_frame::Frame::End(e)) => {
                end = Some(e);
                Ok(())
            }
            _ => Ok(()),
        },
    )
    .map_err(boxed)?;
    let end = end.ok_or("the copy ended early")?;
    println!(
        "copied {} records and {} files from {from}",
        end.records, end.files
    );
    let key_ids = kernel_keys_of(&flags, &end.kernel_keys, "the source")?;
    masked_done(
        store.as_ref(),
        &vault,
        &format!("store {from}"),
        &flags,
        &key_ids,
    )?;
    let report = store.verify(&key_ids)?;
    Ok(report_verify(&report))
}

/// The kernel keys to check a copied store with: those named, else those the source names.
fn kernel_keys_of(flags: &StoreFlags, named: &[String], what: &str) -> Result<Vec<String>> {
    if !flags.kernel_pubs.is_empty() {
        return flags
            .kernel_pubs
            .iter()
            .map(|k| key_id_of("--kernel-pub", k))
            .collect();
    }
    if !named.is_empty() {
        println!(
            "checked with the kernel keys {what} names: {}; compare them with the source's \
             kernel .pub files, or name those with --kernel-pub",
            named.join(", ")
        );
    }
    Ok(named.to_vec())
}

/// `kernable erasures apply <addr> <key> <file>`: submits each erasing command of the list
/// `restore --reapply-erasures` wrote again, signed with `key`, so the erasures happen again
/// through the kernel as they did: new events, the vault values deleted.
async fn erasures_apply(addr: &str, key: &str, file: &str) -> Result<bool> {
    let text = fs::read_to_string(file).map_err(|e| format!("{file}: {e}"))?;
    let erasures = backup::read_erasures(&text).map_err(|e| format!("{file}: {e}"))?;
    let mut all = true;
    for e in &erasures {
        println!("{}", e.line());
        match e.again(&random_id()) {
            Ok(command) => all &= submit(addr, key, command).await?,
            Err(why) => {
                println!("  not submitted: {why}");
                all = false;
            }
        }
    }
    println!(
        "{} erasure{} in {file}{}",
        erasures.len(),
        if erasures.len() == 1 { "" } else { "s" },
        if all {
            ", all applied again"
        } else {
            ": not all applied again (above)"
        }
    );
    Ok(all)
}

async fn partitions_apply(addr: &str, key_path: &str, path: &str) -> Result<bool> {
    let key = signing::read_signing_key(key_path)?;
    let json: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(path)?).map_err(|e| format!("{path}: {e}"))?;
    let text = |field: &str| -> Result<String> {
        Ok(json
            .get(field)
            .and_then(|v| v.as_str())
            .ok_or_else(|| format!("{path}: {field} is a partition's name"))?
            .to_owned())
    };
    let partitions = json
        .get("partitions")
        .and_then(|v| v.as_object())
        .ok_or_else(|| format!("{path}: partitions maps names to address lists"))?
        .iter()
        .map(|(name, addresses)| {
            let addresses: Vec<String> = serde_json::from_value(addresses.clone())
                .map_err(|_| format!("{path}: partition {name} needs a list of addresses"))?;
            Ok(Partition {
                name: name.clone(),
                addresses,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    let tenants = match json.get("tenants") {
        None => Vec::new(),
        Some(serde_json::Value::Object(map)) => map
            .iter()
            .map(|(tenant, partition)| {
                Ok(TenantPartition {
                    tenant: tenant.clone(),
                    partition: partition
                        .as_str()
                        .ok_or_else(|| format!("{path}: tenant {tenant} names a partition"))?
                        .to_owned(),
                })
            })
            .collect::<Result<Vec<_>>>()?,
        Some(_) => return Err(format!("{path}: tenants maps tenants to partitions").into()),
    };
    let mut map = PartitionMap {
        epoch: json
            .get("epoch")
            .and_then(|v| v.as_u64())
            .ok_or_else(|| format!("{path}: epoch is a number"))?,
        partitions,
        tenants,
        default: text("default")?,
        control: text("control")?,
        issued_at: now_ms(),
        sig: None,
        protocol: kernable_core::PROTOCOL,
        moving: Vec::new(),
        moved: Vec::new(),
        copying: Vec::new(),
    };
    // Moves stay as the held map has them: one in progress is finished with `partitions move`.
    if let Some(held) = held_map(addr, key_path).await? {
        if let Some(m) = held.moving.first().or(held.copying.first()) {
            return Err(format!(
                "tenant {} is moving from {} to {}; finish it first: kernable partitions move {addr} {key_path} {} {}",
                m.tenant, m.from, m.to, m.tenant, m.to
            )
            .into());
        }
        map.moved = held.moved;
    }
    apply_map(addr, key_path, &key, &mut map).await?;
    println!(
        "applied partition map epoch {} ({} partitions, {} tenants listed, default {})",
        map.epoch,
        map.partitions.len(),
        map.tenants.len(),
        map.default
    );
    Ok(true)
}

/// Signs `map` and applies it on the control partition at `addr`.
async fn apply_map(
    addr: &str,
    key_path: &str,
    key: &ed25519_dalek::SigningKey,
    map: &mut PartitionMap,
) -> Result<()> {
    map.issued_at = now_ms();
    map.protocol = kernable_core::PROTOCOL;
    map.sig = Some(signing::sign(key, &signing::partitions_message(map)));
    let mut request = tonic::Request::new(map.clone());
    with_key_grant(&mut request, key_path)?;
    PartitionServiceClient::new(connect(addr).await?)
        .max_decoding_message_size(MAX_MESSAGE_BYTES)
        .max_encoding_message_size(MAX_MESSAGE_BYTES)
        .apply(request)
        .await?;
    Ok(())
}

/// The map the kernel at `addr` holds, if any.
async fn held_map(addr: &str, key_path: &str) -> Result<Option<PartitionMap>> {
    let mut request = tonic::Request::new(MapRequest {
        protocol: kernable_core::PROTOCOL,
    });
    with_key_grant(&mut request, key_path)?;
    match PartitionServiceClient::new(connect(addr).await?)
        .max_decoding_message_size(MAX_MESSAGE_BYTES)
        .max_encoding_message_size(MAX_MESSAGE_BYTES)
        .map(request)
        .await
    {
        Ok(map) => Ok(Some(map.into_inner())),
        Err(s) if s.code() == tonic::Code::NotFound => Ok(None),
        Err(s) => Err(s.into()),
    }
}

/// Waits until partition `to` has copied `tenant` for the move or copy of `epoch`: asked through
/// the control partition at `control` (which asks `to`, through a relay if it is at another
/// site), else at `to`'s own `addresses`.
async fn wait_copied(
    control: &str,
    addresses: &[String],
    key_path: &str,
    tenant: &str,
    to: &str,
    epoch: u64,
) -> Result<kernable_core::proto::MoveStatus> {
    let started = std::time::Instant::now();
    let mut said = std::time::Instant::now();
    loop {
        let asks = std::iter::once((control, to)).chain(addresses.iter().map(|a| (a.as_str(), "")));
        for (address, partition) in asks {
            let mut request = tonic::Request::new(MoveStatusRequest {
                tenant: tenant.to_owned(),
                protocol: kernable_core::PROTOCOL,
                partition: partition.to_owned(),
            });
            with_key_grant(&mut request, key_path)?;
            let Ok(channel) = connect(address).await else {
                continue;
            };
            match PartitionServiceClient::new(channel)
                .max_decoding_message_size(MAX_MESSAGE_BYTES)
                .max_encoding_message_size(MAX_MESSAGE_BYTES)
                .moving(request)
                .await
            {
                Ok(s) if s.get_ref().done && s.get_ref().epoch == epoch => {
                    return Ok(s.into_inner());
                }
                Ok(_) => break,
                Err(_) => continue,
            }
        }
        if said.elapsed() > std::time::Duration::from_secs(10) {
            said = std::time::Instant::now();
            println!(
                "still copying ({}s); partition {to}'s log says why if it takes long",
                started.elapsed().as_secs()
            );
        }
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    }
}

async fn partitions_move(addr: &str, key_path: &str, tenant: &str, to: &str) -> Result<bool> {
    let key = signing::read_signing_key(key_path)?;
    let held = held_map(addr, key_path)
        .await?
        .ok_or("the control partition holds no partition map; apply one first")?;
    let addresses = held
        .partitions
        .iter()
        .find(|p| p.name == to)
        .map(|p| p.addresses.clone())
        .ok_or_else(|| format!("the map lists no partition {to}"))?;
    let started = std::time::Instant::now();
    // The move, and when the tenant stopped.
    let (m, stopped) = match held.moving.iter().find(|m| m.tenant == tenant) {
        Some(m) if m.to == to => {
            println!(
                "tenant {tenant} is moving from {} to {to} already; waiting for the copy",
                m.from
            );
            (m.clone(), std::time::Instant::now())
        }
        Some(m) => {
            return Err(format!(
                "tenant {tenant} is moving to {} already; finish that first",
                m.to
            )
            .into());
        }
        None => {
            // 1. Copy the tenant while it runs, unless that is under way already.
            let c = match held.copying.iter().find(|m| m.tenant == tenant) {
                Some(c) if c.to == to => {
                    println!("tenant {tenant} is being copied to {to} already; waiting for it");
                    c.clone()
                }
                Some(c) => {
                    return Err(format!(
                        "tenant {tenant} is being copied to {} already; finish that first",
                        c.to
                    )
                    .into());
                }
                None => {
                    let from = partition_of(&held, tenant).to_owned();
                    if from == to {
                        return Err(format!("tenant {tenant} is on partition {to} already").into());
                    }
                    let mut map = held.clone();
                    map.epoch += 1;
                    let c = TenantMove {
                        tenant: tenant.to_owned(),
                        from,
                        to: to.to_owned(),
                        epoch: map.epoch,
                        ..Default::default()
                    };
                    map.copying.push(c.clone());
                    apply_map(addr, key_path, &key, &mut map).await?;
                    println!(
                        "map epoch {}: tenant {tenant} is copied from {} to {to} while it runs",
                        map.epoch, c.from
                    );
                    c
                }
            };
            let copied = wait_copied(addr, &addresses, key_path, tenant, to, c.epoch).await?;
            println!(
                "copied while it ran in {}s (source head {})",
                started.elapsed().as_secs(),
                copied.source_head
            );
            // 2. The map that stops the tenant for the rest.
            let mut map = held_map(addr, key_path)
                .await?
                .ok_or("the control partition lost its partition map")?;
            map.epoch += 1;
            map.copying.retain(|x| x.tenant != tenant);
            let m = TenantMove {
                epoch: map.epoch,
                ..c
            };
            map.moving.push(m.clone());
            let stopped = std::time::Instant::now();
            apply_map(addr, key_path, &key, &mut map).await?;
            println!(
                "map epoch {}: tenant {tenant} moves from {} to {to}; its requests wait meanwhile",
                map.epoch, m.from
            );
            (m, stopped)
        }
    };
    // 3. Wait until the target has copied the rest.
    let status = wait_copied(addr, &addresses, key_path, tenant, to, m.epoch).await?;
    // 4. The map with the tenant on the target, from the map held now.
    let mut map = held_map(addr, key_path)
        .await?
        .ok_or("the control partition lost its partition map")?;
    map.epoch += 1;
    map.moving.retain(|x| x.tenant != tenant);
    map.tenants.retain(|t| t.tenant != tenant);
    if map.default != to {
        map.tenants.push(TenantPartition {
            tenant: tenant.to_owned(),
            partition: to.to_owned(),
        });
    }
    map.moved.push(TenantMove {
        source_head: status.source_head,
        target_after: status.target_after,
        ..m.clone()
    });
    apply_map(addr, key_path, &key, &mut map).await?;
    println!(
        "map epoch {}: tenant {tenant} moved from {} to {to} in {}s, stopped for {} ms (source head {}, target after {})",
        map.epoch,
        m.from,
        started.elapsed().as_secs(),
        stopped.elapsed().as_millis(),
        status.source_head,
        status.target_after
    );
    Ok(true)
}

async fn partitions_show(addr: &str, key_path: &str) -> Result<bool> {
    let map = held_map(addr, key_path)
        .await?
        .ok_or("this kernel holds no partition map")?;
    println!(
        "epoch {}, default {}, control {}",
        map.epoch, map.default, map.control
    );
    for p in &map.partitions {
        println!("partition {}: {}", p.name, p.addresses.join(", "));
    }
    for t in &map.tenants {
        println!("tenant {} -> {}", t.tenant, t.partition);
    }
    for m in &map.copying {
        println!(
            "tenant {} being copied {} -> {} while it runs",
            m.tenant, m.from, m.to
        );
    }
    for m in &map.moving {
        println!("tenant {} moving {} -> {}", m.tenant, m.from, m.to);
    }
    for m in &map.moved {
        println!(
            "tenant {} moved {} -> {} (source head {}, target after {})",
            m.tenant, m.from, m.to, m.source_head, m.target_after
        );
    }
    Ok(true)
}

async fn promote(addr: &str, key_path: &str) -> Result<bool> {
    let key = signing::read_signing_key(key_path)?;
    let issued_at = now_ms();
    let mut request = tonic::Request::new(PromoteRequest {
        issued_at,
        sig: Some(signing::sign(&key, &signing::promote_message(issued_at))),
        protocol: kernable_core::PROTOCOL,
    });
    with_key_grant(&mut request, key_path)?;
    let result = ReplicationServiceClient::new(connect(addr).await?)
        .max_decoding_message_size(MAX_MESSAGE_BYTES)
        .max_encoding_message_size(MAX_MESSAGE_BYTES)
        .promote(request)
        .await?
        .into_inner();
    println!(
        "promoted {addr}: it serves as the primary from record {}",
        result.seq
    );
    Ok(true)
}

/// `kernable switchover <addr> <key>`: the primary hands its role to its standby in sync.
async fn switchover(addr: &str, key_path: &str) -> Result<bool> {
    let key = signing::read_signing_key(key_path)?;
    let issued_at = now_ms();
    let mut request = tonic::Request::new(SwitchoverRequest {
        issued_at,
        sig: Some(signing::sign(&key, &signing::switchover_message(issued_at))),
        protocol: kernable_core::PROTOCOL,
    });
    with_key_grant(&mut request, key_path)?;
    let result = ReplicationServiceClient::new(connect(addr).await?)
        .max_decoding_message_size(MAX_MESSAGE_BYTES)
        .max_encoding_message_size(MAX_MESSAGE_BYTES)
        .switchover(request)
        .await?
        .into_inner();
    println!(
        "switched over: {} is the primary now, from record {}; {addr} stops (to follow it, start it again: in a pair as before, otherwise with --follow)",
        result.standby, result.seq
    );
    Ok(true)
}

/// `kernable switchover --socket <admin.sock>`: the same, on the kernel's local socket, with no
/// key: whoever may reach the socket (the kernel's user and root) may switch over.
fn switchover_local(socket: &str) -> Result<bool> {
    let (status, body) = local_request(socket, "POST", "/api/switchover")?;
    let answer: serde_json::Value = serde_json::from_slice(&body)
        .map_err(|_| format!("{socket}: {}", String::from_utf8_lossy(&body).trim()))?;
    if status != 200 {
        return Err(answer["message"]
            .as_str()
            .unwrap_or("the kernel refused the switchover")
            .to_owned()
            .into());
    }
    println!(
        "switched over: {} is the primary now, from record {}; the kernel at {socket} stops (to follow it, start it again: in a pair as before, otherwise with --follow)",
        answer["standby"].as_str().unwrap_or_default(),
        answer["seq"]
    );
    Ok(true)
}

/// A channel to the kernel at `addr`, over mutual TLS when `KERNABLE_TLS_CA`,
/// `KERNABLE_TLS_CERT` and `KERNABLE_TLS_KEY` name the files, as for the SDKs.
async fn connect(addr: &str) -> Result<tonic::transport::Channel> {
    let var = |name: &str| std::env::var(name).ok().filter(|v| !v.is_empty());
    match (
        var("KERNABLE_TLS_CA"),
        var("KERNABLE_TLS_CERT"),
        var("KERNABLE_TLS_KEY"),
    ) {
        (Some(ca), Some(cert), Some(key)) => {
            let tls = transport::Tls {
                ca: ca.into(),
                cert: cert.into(),
                key: key.into(),
            };
            Ok(transport::connect_tls(addr, &tls)
                .await
                .map_err(|e| e.to_string())?)
        }
        _ => Ok(transport::connect(addr).await?),
    }
}

/// A key ID given to `flag` as itself or as the path of a `.pub` file.
fn key_id_of(flag: &str, key: &str) -> Result<String> {
    config::key_id(flag, key).map_err(boxed)
}

fn keys_new(name: &str) -> Result<bool> {
    println!("{}", write_key(name)?);
    Ok(true)
}

/// `kernable keys vault <instance.key> <file>`: the vault key derived from an instance key.
fn keys_vault(instance: &str, file: &str) -> Result<bool> {
    let seed = signing::read_secret(instance).map_err(|e| format!("{instance}: {e}"))?;
    let vault = kernable_kernel::instance::vault_key(&seed);
    let mut options = fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    options
        .open(file)
        .map_err(|e| format!("{file}: {e}"))?
        .write_all(Zeroizing::new(format!("{}\n", hex::encode(*vault))).as_bytes())?;
    println!(
        "wrote the vault key {} of the instance {} to {file}",
        signing::vault_key_id(&vault),
        signing::key_id(&ed25519_dalek::SigningKey::from_bytes(&seed).verifying_key())
    );
    Ok(true)
}

/// Writes `<name>.key` (secret, never overwritten) and `<name>.pub`; returns the key ID.
fn write_key(name: &str) -> Result<String> {
    let key = signing::generate_key();
    let key_id = signing::key_id(&key.verifying_key());
    let mut options = fs::OpenOptions::new();
    options.write(true).create_new(true);
    // Readable by the owner only.
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    options
        .open(format!("{name}.key"))?
        .write_all(Zeroizing::new(format!("{}\n", hex::encode(key.as_bytes()))).as_bytes())?;
    fs::write(format!("{name}.pub"), format!("{key_id}\n"))?;
    Ok(key_id)
}

fn checkpoint(store: &str, key: &str) -> Result<bool> {
    let key = signing::read_signing_key(key)?;
    match kernable_store::open(store)?.checkpoint(&key, now_ms())? {
        Some(cp) => println!("checkpoint at position {}", cp.global_position),
        None => println!("no events yet"),
    }
    Ok(true)
}

/// 0: intact; 1: tampered; 2: intact, but something was signed by a revoked key.
fn verify(store: &str, keys: &[&str]) -> Result<ExitCode> {
    let key_ids = keys
        .iter()
        .map(|k| Ok(signing::key_id(&signing::read_verifying_key(k)?)))
        .collect::<Result<Vec<_>>>()?;
    let store = kernable_store::open_read_only(store)?;
    let mark = store.copy_mark()?;
    if let Some(mark) = &mark {
        println!(
            "a masked copy (a preview) of {}",
            kernable_kernel::copy::describe(mark)
        );
    }
    let (key_ids, added) = kernable_kernel::copy::verifying_keys(mark.as_ref(), &key_ids);
    if !added.is_empty() {
        println!(
            "with the source's kernel keys the copy's mark names: {}; compare them with the \
             source's kernel .pub files",
            added.join(", ")
        );
    }
    let report = store.verify(&key_ids)?;
    Ok(report_verify(&report))
}

/// Prints a verify report; the exit code of `kernable verify`.
fn report_verify(report: &kernable_store::Report) -> ExitCode {
    println!(
        "{} events, {} commands, {} checkpoints, {} events after the last checkpoint",
        report.events, report.commands, report.checkpoints, report.unanchored
    );
    for p in &report.problems {
        println!("PROBLEM {p}");
    }
    for s in &report.suspects {
        println!("SUSPECT {s}");
    }
    if !report.is_ok() {
        println!("TAMPERED");
        ExitCode::FAILURE
    } else if !report.suspects.is_empty() {
        println!("OK, {} suspect", report.suspects.len());
        ExitCode::from(2)
    } else {
        println!("OK");
        ExitCode::SUCCESS
    }
}

/// The flags of `export` and `import`: the stores as `kernable start` names them.
struct StoreFlags {
    store: String,
    data: String,
    /// The vault store and its key: a vault key's file (`--vault-key`), or an instance key's
    /// (`--instance-key`) the vault key is derived from.
    vault: Option<VaultFlags>,
    kernel_pubs: Vec<String>,
}

impl StoreFlags {
    fn parse(flags: &[&str], kernel_pubs: bool) -> Result<Self> {
        let mut values: HashMap<&str, Vec<&str>> = HashMap::new();
        let mut known = vec![
            "--store",
            "--data-store",
            "--vault-store",
            "--vault-key",
            "--instance-key",
        ];
        if kernel_pubs {
            known.push("--kernel-pub");
        }
        let mut rest = flags.iter();
        while let Some(flag) = rest.next() {
            if !known.contains(flag) {
                return Err(format!("unknown flag {flag}").into());
            }
            let value = rest.next().ok_or_else(|| format!("{flag} needs a value"))?;
            values.entry(flag).or_default().push(value);
        }
        let one = |flag: &str, default: &str| -> Result<String> {
            match values.get(flag).map(Vec::as_slice) {
                None => Ok(default.to_owned()),
                Some([v]) => Ok((*v).to_owned()),
                Some(_) => Err(format!("{flag} is given twice").into()),
            }
        };
        let store = || one("--vault-store", "sqlite:vault.db");
        let vault = match (
            values.contains_key("--vault-key"),
            values.contains_key("--instance-key"),
        ) {
            (true, true) => {
                return Err("give --vault-key or --instance-key, not both".into());
            }
            (true, false) => Some(VaultFlags {
                store: store()?,
                key: one("--vault-key", "")?,
                derived: false,
            }),
            (false, true) => Some(VaultFlags {
                store: store()?,
                key: one("--instance-key", "")?,
                derived: true,
            }),
            (false, false) if values.contains_key("--vault-store") => {
                return Err("--vault-store needs --vault-key or --instance-key".into());
            }
            (false, false) => None,
        };
        Ok(StoreFlags {
            store: one("--store", "sqlite:kernable.db")?,
            data: one("--data-store", "file:data")?,
            vault,
            kernel_pubs: values
                .get("--kernel-pub")
                .map(|v| v.iter().map(|s| (*s).to_owned()).collect())
                .unwrap_or_default(),
        })
    }

    fn open_vault(&self) -> Result<Option<kernable_store::vault::Vault>> {
        let Some(VaultFlags {
            store,
            key,
            derived,
        }) = &self.vault
        else {
            return Ok(None);
        };
        let secret = signing::read_secret(key).map_err(|e| match e.kind() {
            io::ErrorKind::InvalidData => format!("{key}: not a 32-byte key in hex").into(),
            _ => Box::<dyn std::error::Error>::from(format!("{key}: {e}")),
        })?;
        let key = match derived {
            true => kernable_kernel::instance::vault_key(&secret),
            false => secret,
        };
        Ok(Some(kernable_store::vault::Vault::open(store, &key)?))
    }
}

/// The vault of `export`, `import`, `copy` and `restore`.
#[derive(Clone, Default)]
struct VaultFlags {
    store: String,
    /// The vault key's file, or with `derived` the instance key's.
    key: String,
    derived: bool,
}

fn boxed(e: BoxError) -> Box<dyn std::error::Error> {
    e
}

/// A new export file, readable by its owner only; never overwrites one.
fn create_export(file: &str) -> Result<export::Writer<io::BufWriter<fs::File>>> {
    let mut options = fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    let out = options.open(file).map_err(|e| format!("{file}: {e}"))?;
    Ok(export::Writer::new(io::BufWriter::new(out))?)
}

fn exported(file: &str, end: &kernable_core::proto::ExportEnd) {
    println!(
        "exported {} records, {} vault values and {} files to {file}",
        end.records, end.vault_values, end.files
    );
    if !end.kernel_keys.is_empty() {
        println!("signed by the kernel keys {}", end.kernel_keys.join(", "));
    }
}

/// Writes the frames to `file`; deletes it if they do not reach their end.
fn write_export(
    file: &str,
    frames: impl FnOnce(&mut dyn FnMut(kernable_core::proto::ExportFrame) -> Result<bool>) -> Result<()>,
) -> Result<bool> {
    let mut writer = create_export(file)?;
    let mut end = None;
    let outcome = frames(&mut |frame| {
        if let Some(kernable_core::proto::export_frame::Frame::End(e)) = &frame.frame {
            end = Some(e.clone());
        }
        Ok(writer.write(frame)?)
    });
    let done = outcome.and_then(|()| {
        let file = writer
            .into_inner()
            .into_inner()
            .map_err(|e| e.into_error())?;
        file.sync_all()?;
        end.ok_or_else(|| "the export ended early".into())
    });
    match done {
        Ok(end) => {
            exported(file, &end);
            Ok(true)
        }
        Err(e) => {
            let _ = fs::remove_file(file);
            Err(e)
        }
    }
}

/// `kernable export <addr> <key> <file>`: the running kernel streams its export.
async fn export_running(addr: &str, key_path: &str, file: &str) -> Result<bool> {
    let key = signing::read_signing_key(key_path)?;
    let issued_at = now_ms();
    let mut request = tonic::Request::new(ExportRequest {
        issued_at,
        sig: Some(signing::sign(&key, &signing::export_message(issued_at))),
        protocol: kernable_core::PROTOCOL,
    });
    with_key_grant(&mut request, key_path)?;
    let mut stream = ExportServiceClient::new(connect(addr).await?)
        .max_decoding_message_size(MAX_MESSAGE_BYTES)
        .max_encoding_message_size(MAX_MESSAGE_BYTES)
        .export(request)
        .await?
        .into_inner();
    let mut writer = create_export(file)?;
    let mut end = None;
    let outcome: Result<()> = async {
        while let Some(frame) = stream.message().await? {
            if let Some(kernable_core::proto::export_frame::Frame::End(e)) = &frame.frame {
                end = Some(e.clone());
            }
            if writer.write(frame)? {
                break;
            }
        }
        let out = writer
            .into_inner()
            .into_inner()
            .map_err(|e| e.into_error())?;
        out.sync_all()?;
        Ok(())
    }
    .await;
    match (outcome, end) {
        (Ok(()), Some(end)) => {
            exported(file, &end);
            Ok(true)
        }
        (Ok(()), None) => {
            let _ = fs::remove_file(file);
            Err("the kernel ended the export early".into())
        }
        (Err(e), _) => {
            let _ = fs::remove_file(file);
            Err(e)
        }
    }
}

/// `kernable export <file> [flags]`: stopped stores, read directly.
fn export_stopped(file: &str, flags: &[&str]) -> Result<bool> {
    let flags = StoreFlags::parse(flags, false)?;
    let store = kernable_store::open_read_only(&flags.store)?;
    let vault = flags.open_vault()?;
    let data = kernable_store::data::open(&flags.data)?;
    let source = export::Source {
        store: store.as_ref(),
        vault: vault.as_ref(),
        data: data.as_ref(),
        partition: "",
        masked: false,
    };
    write_export(file, |write| {
        export::produce(&source, &mut |frame| {
            write(frame).map(|_| ()).map_err(|e| e.to_string().into())
        })
        .map_err(boxed)?;
        Ok(())
    })
}

/// `kernable import <file> [flags]`: fills new, empty stores, then checks the store.
fn import(file: &str, flags: &[&str]) -> Result<ExitCode> {
    let (mask, flags) = mask_flags(flags, "--with-files")?;
    let flags = StoreFlags::parse(&flags, true)?;
    let store = kernable_store::open(&flags.store)?;
    let (vault, masked) = match mask {
        Some(_) => {
            if !export::empty(store.as_ref()).map_err(boxed)? {
                return Err("the store holds data already: import into new, empty stores".into());
            }
            (None, Some(masked_vault(&flags)?))
        }
        None => (flags.open_vault()?, None),
    };
    let data = kernable_store::data::open(&flags.data)?;
    let target = export::Target {
        store: store.as_ref(),
        vault: vault.as_ref(),
        data: data.as_ref(),
        mask,
    };
    let imported = export::import(Path::new(file), &target).map_err(boxed)?;
    let end = &imported.end;
    match &masked {
        Some(vault) => {
            println!(
                "imported {} records and {} files; left out {} vault values",
                end.records,
                if mask.is_some_and(|m| m.with_files) {
                    end.files
                } else {
                    0
                },
                end.vault_values
            );
            // The keys the copy is checked with, which its mark carries; said below.
            let keys = match flags.kernel_pubs.is_empty() {
                true => end.kernel_keys.clone(),
                false => flags
                    .kernel_pubs
                    .iter()
                    .map(|k| key_id_of("--kernel-pub", k))
                    .collect::<Result<Vec<_>>>()?,
            };
            masked_done(
                store.as_ref(),
                vault,
                &format!("export {file}"),
                &flags,
                &keys,
            )?;
        }
        None => println!(
            "imported {} records, {} vault values and {} files",
            end.records, end.vault_values, end.files
        ),
    }
    let key_ids = kernel_keys_of(&flags, &end.kernel_keys, "the export")?;
    let report = store.verify(&key_ids)?;
    Ok(report_verify(&report))
}

fn vault_rekey(vault: &str, old: &str, new: &str) -> Result<bool> {
    let read = |path: &str| -> Result<Zeroizing<[u8; 32]>> {
        signing::read_secret(path).map_err(|e| match e.kind() {
            io::ErrorKind::InvalidData => format!("{path}: not a 32-byte key in hex").into(),
            _ => e.into(),
        })
    };
    let (old, new) = (read(old)?, read(new)?);
    let count = kernable_store::vault::Vault::open(vault, &old)?.rekey(&new)?;
    println!(
        "re-encrypted {count} values; start the kernel with the instance key the new vault key \
         belongs to"
    );
    Ok(true)
}

fn listeners(store: &str) -> Result<bool> {
    let store = kernable_store::open_read_only(store)?;
    let memberships = memberships_of(store.as_ref())?;
    for l in store.listeners()? {
        let types = match l.event_types.as_slice() {
            [] => "*".to_owned(),
            types => types.join(","),
        };
        let middleware: String = l
            .middlewares
            .iter()
            .map(|m| {
                let when = if m.when() == When::After {
                    "after"
                } else {
                    "before"
                };
                format!(
                    " middleware {when} order {} checks {}",
                    m.order,
                    m.types.join(",")
                )
            })
            .collect();
        let base = l.name.split_once('@').map_or(l.name.as_str(), |(n, _)| n);
        let unlisted = memberships
            .get(&l.service)
            .is_some_and(|m| !m.listeners.iter().chain(&m.middlewares).any(|n| *n == base));
        let service = match (l.service.as_str(), unlisted) {
            ("", _) => String::new(),
            (service, false) => format!(" service {service}"),
            (service, true) => format!(" service {service} (not listed: counts for nobody)"),
        };
        let parked = match l.parked.len() {
            0 => String::new(),
            n => format!(" parked {n}"),
        };
        println!(
            "{} order {} position {} types {types} key {}{service}{middleware}{parked} last seen {}",
            l.name,
            l.order,
            l.position,
            l.key_id,
            config::utc(l.last_seen)
        );
    }
    Ok(true)
}

fn parked(store: &str) -> Result<bool> {
    for l in kernable_store::open_read_only(store)?.listeners()? {
        for p in &l.parked {
            let retry = if p.retry { " retrying" } else { "" };
            println!(
                "{} position {} {} {} attempts {} parked {}{retry}: {}",
                l.name,
                p.position,
                p.event_type,
                p.code,
                p.attempts,
                config::utc(p.parked_at),
                p.message
            );
        }
    }
    Ok(true)
}

/// Delivers a listener's parked events again, or dismisses them: `which` is a position or
/// `--all`. Exit 1 if none of them is parked.
async fn retry(addr: &str, key_path: &str, name: &str, which: &str, dismiss: bool) -> Result<bool> {
    let positions = match which {
        "--all" => Vec::new(),
        p => vec![
            p.parse::<u64>()
                .ok()
                .filter(|p| *p > 0)
                .ok_or_else(|| format!("{p} is not a position; give one, or --all"))?,
        ],
    };
    let key = signing::read_signing_key(key_path)?;
    let issued_at = now_ms();
    let mut request = tonic::Request::new(RetryRequest {
        sig: Some(signing::sign(
            &key,
            &signing::retry_message(name, &positions, dismiss, issued_at),
        )),
        listener: name.to_owned(),
        positions,
        dismiss,
        issued_at,
        protocol: kernable_core::PROTOCOL,
    });
    with_key_grant(&mut request, key_path)?;
    let applied = ListenerServiceClient::new(connect(addr).await?)
        .max_decoding_message_size(MAX_MESSAGE_BYTES)
        .max_encoding_message_size(MAX_MESSAGE_BYTES)
        .retry(request)
        .await?
        .into_inner()
        .positions;
    if applied.is_empty() {
        println!("no parked event {which} of {name}");
        return Ok(false);
    }
    let what = if dismiss { "dismissed" } else { "retrying" };
    let list: Vec<String> = applied.iter().map(u64::to_string).collect();
    println!(
        "{what} {} parked events of {name}: {}",
        applied.len(),
        list.join(" ")
    );
    Ok(true)
}

/// The processes in `store`, each with its versions (oldest first) and whether it is removed.
type Processes = std::collections::BTreeMap<
    String,
    (
        Vec<kernable_core::proto::ProcessRecord>,
        bool,
        Option<kernable_core::proto::RequestContext>,
    ),
>;

fn processes_of(store: &str) -> Result<Processes> {
    let mut all = Processes::new();
    for r in kernable_store::open_read_only(store)?.processes()? {
        let entry = all.entry(r.name.clone()).or_default();
        if r.version == 0 {
            entry.1 = r.removed;
            entry.2 = r.acting;
        } else {
            entry.0.push(r);
        }
    }
    Ok(all)
}

fn processes_list(store: &str) -> Result<bool> {
    for (name, (versions, removed, acting)) in processes_of(store)? {
        let Some(newest) = versions.last() else {
            continue;
        };
        let acts = match acting {
            Some(a) if a.sender_session.is_empty() => {
                format!("{} of tenant {}", a.sender_identity, a.sender_tenant)
            }
            Some(a) => format!(
                "{} of tenant {}, session {}",
                a.sender_identity, a.sender_tenant, a.sender_session
            ),
            None => format!("process:{name}"),
        };
        println!(
            "{name} version {} {} acts as {acts} (registered {} by {})",
            newest.version,
            if removed { "removed" } else { "active" },
            config::utc(newest.recorded_at),
            newest.sig.as_ref().map_or("", |s| s.key_id.as_str())
        );
    }
    Ok(true)
}

fn processes_show(store: &str, name: &str, version: Option<&str>) -> Result<bool> {
    let version = match version {
        None => None,
        Some(v) => Some(
            v.parse::<u32>()
                .ok()
                .filter(|v| *v > 0)
                .ok_or_else(|| format!("{v} is not a version (1, 2, …)"))?,
        ),
    };
    let all = processes_of(store)?;
    let found = all.get(name).and_then(|(versions, _, _)| match version {
        None => versions.last(),
        Some(v) => versions.iter().find(|r| r.version == v),
    });
    let Some(record) = found else {
        match version {
            None => println!("no process {name}"),
            Some(v) => println!("no version {v} of process {name}"),
        }
        return Ok(false);
    };
    let model: serde_json::Value = serde_json::from_slice(&record.model)?;
    println!("{}", serde_json::to_string_pretty(&model)?);
    Ok(true)
}

/// Resolves a case's incident, signed with `key_path` (granted `process` for the process).
async fn processes_resolve(
    addr: &str,
    key_path: &str,
    process: &str,
    case: &str,
    tenant: &str,
    action: &str,
) -> Result<bool> {
    let key = signing::read_signing_key(key_path)?;
    let issued_at = now_ms();
    let mut request = tonic::Request::new(kernable_core::proto::ProcessResolution {
        process: process.to_owned(),
        case_id: case.to_owned(),
        tenant_id: tenant.to_owned(),
        action: action.to_owned(),
        issued_at,
        sig: Some(signing::sign(
            &key,
            &signing::process_resolve_message(process, case, tenant, action, issued_at),
        )),
        protocol: kernable_core::PROTOCOL,
    });
    with_key_grant(&mut request, key_path)?;
    let resolved = kernable_core::proto::process_service_client::ProcessServiceClient::new(
        connect(addr).await?,
    )
    .max_decoding_message_size(MAX_MESSAGE_BYTES)
    .max_encoding_message_size(MAX_MESSAGE_BYTES)
    .resolve(request)
    .await?
    .into_inner();
    let done = match action {
        "retry" => "retrying",
        "skip" => "skipped the step of",
        _ => "cancelled",
    };
    println!(
        "{done} case {case} of {process} (tenant {})",
        resolved.tenant_id
    );
    Ok(true)
}

fn processes_cases(store: &str, process: &str, state: Option<&str>) -> Result<bool> {
    let store = kernable_store::open_read_only(store)?;
    for ((tenant, case), events) in kernable_kernel::process_engine::cases_in(&*store, process)? {
        let (now, step) = kernable_kernel::process_engine::case_state(&events);
        if state.is_some_and(|s| s != now) {
            continue;
        }
        let since = events.last().map_or(0, |e| e.created_at);
        println!(
            "{tenant} {case} {now} {step} (since {})",
            config::utc(since)
        );
    }
    Ok(true)
}

fn processes_case(store: &str, process: &str, case: &str) -> Result<bool> {
    let store = kernable_store::open_read_only(store)?;
    let cases = kernable_kernel::process_engine::cases_in(&*store, process)?;
    let mut found = false;
    for ((tenant, id), events) in cases {
        if id != case {
            continue;
        }
        found = true;
        println!("tenant {tenant}");
        for e in events {
            println!(
                "{} v{} {} {}",
                config::utc(e.created_at),
                e.version,
                e.event_type,
                String::from_utf8_lossy(&e.payload)
            );
        }
    }
    if !found {
        println!("no case {case} of process {process}");
    }
    Ok(found)
}

/// Removes a process, signed with `key_path` (granted `process` for it).
async fn processes_remove(addr: &str, key_path: &str, name: &str) -> Result<bool> {
    let key = signing::read_signing_key(key_path)?;
    let issued_at = now_ms();
    let mut request = tonic::Request::new(kernable_core::proto::ProcessRemoval {
        name: name.to_owned(),
        issued_at,
        sig: Some(signing::sign(
            &key,
            &signing::process_remove_message(name, issued_at),
        )),
        protocol: kernable_core::PROTOCOL,
    });
    with_key_grant(&mut request, key_path)?;
    let removed = kernable_core::proto::process_service_client::ProcessServiceClient::new(
        connect(addr).await?,
    )
    .max_decoding_message_size(MAX_MESSAGE_BYTES)
    .max_encoding_message_size(MAX_MESSAGE_BYTES)
    .remove(request)
    .await?
    .into_inner()
    .removed;
    if removed {
        println!("removed {name}: it starts no new cases");
    } else {
        println!("{name} was removed already");
    }
    Ok(removed)
}

fn workers(store: &str) -> Result<bool> {
    for w in kernable_store::open_read_only(store)?.workers()? {
        let service = match w.service.as_str() {
            "" => String::new(),
            service => format!(" service {service}"),
        };
        println!(
            "{} commands {} key {}{service} last seen {}",
            w.aggregate_type,
            w.command_types.join(","),
            w.key_id,
            config::utc(w.last_seen)
        );
    }
    Ok(true)
}

/// The applied memberships by service.
fn memberships_of(store: &dyn kernable_store::Store) -> Result<HashMap<String, Membership>> {
    Ok(store
        .memberships()?
        .into_iter()
        .filter_map(|r| r.membership)
        .map(|m| (m.service.clone(), m))
        .collect())
}

fn services(store: &str) -> Result<bool> {
    let store = kernable_store::open_read_only(store)?;
    let listeners = store.listeners()?;
    let workers = store.workers()?;
    for r in store.memberships()? {
        let (Some(m), Some(sig)) = (r.membership, r.sig) else {
            continue;
        };
        let metadata: String = m
            .metadata
            .iter()
            .map(|a| format!(" {}={}", a.key, a.value))
            .collect();
        let serving = if m.deployment.is_empty() {
            String::new()
        } else {
            format!(" served by deployment {}", m.deployment)
        };
        println!(
            "{}{metadata}{serving} (applied {} by {})",
            m.service,
            config::utc(r.applied_at),
            sig.key_id
        );
        let registered = |found: bool| if found { "" } else { " (never registered)" };
        for a in &m.workers {
            let found = workers.iter().any(|w| w.aggregate_type == *a);
            println!("  worker {a}{}", registered(found));
        }
        for (kind, names) in [("listener", &m.listeners), ("middleware", &m.middlewares)] {
            for name in names {
                let found = listeners
                    .iter()
                    .any(|l| l.name.split_once('@').map_or(l.name.as_str(), |(n, _)| n) == name);
                println!("  {kind} {name}{}", registered(found));
            }
        }
        let listed = |name: &String| {
            let base = name.split_once('@').map_or(name.as_str(), |(n, _)| n);
            m.listeners.iter().chain(&m.middlewares).any(|n| n == base)
        };
        for l in listeners
            .iter()
            .filter(|l| l.service == m.service && !listed(&l.name))
        {
            println!("  dynamic listener {}", l.name);
        }
    }
    Ok(true)
}

/// Applies the membership in a manifest file, signed with `key_path` (granted `manage`).
/// `flags`: `--deployment <v>`, `--wait <seconds>` (while the deployment has not caught up),
/// `--force` (switch anyway).
async fn apply(addr: &str, key_path: &str, manifest: &str, flags: &[&str]) -> Result<bool> {
    let force = flags.contains(&"--force");
    let flags: Vec<&str> = flags.iter().copied().filter(|f| *f != "--force").collect();
    let values = flag_values(&flags, &["--deployment", "--wait"])?;
    let deployment = values.get("--deployment").map(|v| v[0]);
    let wait: u64 = match values.get("--wait") {
        Some(v) => v[0]
            .parse()
            .map_err(|_| "--wait takes a number of seconds")?,
        None => 0,
    };
    let deadline = std::time::Instant::now() + Duration::from_secs(wait);
    let mut told = false;
    loop {
        match apply_once(addr, key_path, manifest, deployment, force).await {
            Err(e)
                if e.downcast_ref::<tonic::Status>().is_some_and(|s| {
                    s.code() == tonic::Code::FailedPrecondition
                        && s.message().starts_with("not_caught_up")
                }) =>
            {
                if std::time::Instant::now() >= deadline {
                    eprintln!("error: {e}");
                    std::process::exit(3);
                }
                if !told {
                    eprintln!("{e}; waiting up to {wait} s");
                    told = true;
                }
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
            result => return result,
        }
    }
}

async fn apply_once(
    addr: &str,
    key_path: &str,
    manifest: &str,
    deployment: Option<&str>,
    force: bool,
) -> Result<bool> {
    let key = signing::read_signing_key(key_path)?;
    let json: serde_json::Value = serde_json::from_str(&fs::read_to_string(manifest)?)
        .map_err(|e| format!("{manifest}: {e}"))?;
    let strings = |field: &str| -> Result<Vec<String>> {
        match json.get(field) {
            None => Ok(Vec::new()),
            Some(v) => serde_json::from_value(v.clone())
                .map_err(|_| format!("{manifest}: {field} is a list of strings").into()),
        }
    };
    let metadata: Vec<Attribute> = match json.get("metadata") {
        None => Vec::new(),
        Some(serde_json::Value::Object(map)) => map
            .iter()
            .map(|(key, value)| Attribute {
                key: key.clone(),
                value: value
                    .as_str()
                    .map_or_else(|| value.to_string(), str::to_owned),
            })
            .collect(),
        Some(_) => return Err(format!("{manifest}: metadata is an object").into()),
    };
    let membership = Membership {
        service: json
            .get("service")
            .and_then(|s| s.as_str())
            .ok_or_else(|| format!("{manifest}: no service"))?
            .to_owned(),
        workers: strings("workers")?,
        listeners: strings("listeners")?,
        middlewares: strings("middlewares")?,
        metadata,
        issued_at: now_ms(),
        processes: strings("processes")?,
        deployment: match (deployment, json.get("deployment")) {
            (Some(d), _) => d.to_owned(),
            (None, None) => String::new(),
            (None, Some(d)) => d
                .as_str()
                .ok_or_else(|| format!("{manifest}: deployment is a string"))?
                .to_owned(),
        },
    };
    let mut request = tonic::Request::new(ApplyRequest {
        sig: Some(signing::sign(
            &key,
            &signing::membership_message(&membership),
        )),
        membership: Some(membership.clone()),
        protocol: kernable_core::PROTOCOL,
        force,
        no_switch: false,
        no_rollback: false,
    });
    with_key_grant(&mut request, key_path)?;
    MembershipServiceClient::new(connect(addr).await?)
        .max_decoding_message_size(MAX_MESSAGE_BYTES)
        .max_encoding_message_size(MAX_MESSAGE_BYTES)
        .apply(request)
        .await?;
    println!(
        "applied {}: {} workers, {} listeners, {} middlewares",
        membership.service,
        membership.workers.len(),
        membership.listeners.len(),
        membership.middlewares.len()
    );
    Ok(true)
}

/// Sends the key's grant with `request`, if it lies next to the key file.
fn with_key_grant<T>(request: &mut tonic::Request<T>, key_path: &str) -> Result<()> {
    let grant = format!(
        "{}.grant",
        key_path.strip_suffix(".key").unwrap_or(key_path)
    );
    // No grant file next to the key: the request goes without one. Any other failure is said.
    match fs::read_to_string(&grant) {
        Ok(text) => {
            request
                .metadata_mut()
                .insert(GRANT_HEADER, text.trim().parse()?);
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(format!("{grant}: {e}").into()),
    }
    Ok(())
}

fn remove_worker(store: &str, aggregate: &str) -> Result<bool> {
    let store = kernable_store::open(store)?;
    if !store
        .workers()?
        .iter()
        .any(|w| w.aggregate_type == aggregate)
    {
        println!("no aggregate {aggregate}");
        return Ok(false);
    }
    store.save_workers(&[WorkerRecord {
        aggregate_type: aggregate.to_owned(),
        removed: true,
        ..Default::default()
    }])?;
    println!("removed {aggregate}");
    Ok(true)
}

fn schemas(store: &str) -> Result<bool> {
    for (event_type, schema) in kernable_store::open_read_only(store)?.event_schemas()? {
        println!("{event_type} schema {schema}");
    }
    Ok(true)
}

fn deployments_list(store: &str, json: bool) -> Result<bool> {
    let store = kernable_store::open_read_only(store)?;
    let list = kernable_kernel::deployments::list(store.as_ref())?;
    if json {
        println!("{}", serde_json::to_string_pretty(&list)?);
        return Ok(true);
    }
    let empty = Vec::new();
    for d in list["deployments"].as_array().unwrap_or(&empty) {
        println!(
            "{}  {} events, positions {}..{}{}",
            d["deployment"].as_str().unwrap_or_default(),
            d["events"],
            d["firstPosition"],
            d["lastPosition"],
            match d["listeners"].as_array() {
                Some(l) if !l.is_empty() => format!(
                    ", read models {}",
                    l.iter()
                        .filter_map(|n| n.as_str())
                        .collect::<Vec<_>>()
                        .join(", ")
                ),
                _ => String::new(),
            }
        );
    }
    for m in list["services"].as_array().unwrap_or(&empty) {
        let d = m["deployment"].as_str().unwrap_or_default();
        println!(
            "service {} served by {}",
            m["service"].as_str().unwrap_or_default(),
            if d.is_empty() { "every deployment" } else { d }
        );
    }
    Ok(true)
}

fn deployments_since(store_url: &str, args: &[&str]) -> Result<bool> {
    let store = kernable_store::open_read_only(store_url)?;
    let (mut from, mut version, mut json) = (None, None, false);
    let mut args = args.iter();
    while let Some(arg) = args.next() {
        match *arg {
            "--at" => {
                let at = args.next().ok_or("--at needs a UTC time")?;
                let ms = config::utc_ms(at).ok_or_else(|| {
                    format!("--at {at}: not a UTC time like 2026-11-04T13:40:00Z")
                })?;
                from = Some(kernable_kernel::deployments::position_at(
                    store.as_ref(),
                    ms,
                )?);
            }
            "--version" => version = Some(*args.next().ok_or("--version needs a deployment")?),
            "--json" => json = true,
            position => {
                from = Some(
                    position
                        .parse()
                        .map_err(|_| format!("{position}: not a position, nor --at <time>"))?,
                )
            }
        }
    }
    let from = from.ok_or("give a position or --at <time>")?;
    let report = kernable_kernel::deployments::since(store.as_ref(), from, version)?;
    if json {
        println!("{}", serde_json::to_string_pretty(&report)?);
        return Ok(true);
    }
    let empty = Vec::new();
    let list = |field: &str| report[field].as_array().unwrap_or(&empty).clone();
    println!(
        "after position {} (up to {}){}",
        report["from"],
        report["head"],
        version.map_or(String::new(), |v| format!(", events of {v}"))
    );
    for t in list("types") {
        let mark = if t["newType"] == true {
            "  NEW TYPE"
        } else if t["newSchema"] == true {
            "  NEW SCHEMA"
        } else {
            ""
        };
        let by = t["deployment"].as_str().unwrap_or_default();
        println!(
            "  {} schema {}  {} events in {} aggregates, by {}{mark}",
            t["type"].as_str().unwrap_or_default(),
            t["schema"],
            t["events"],
            t["aggregates"],
            if by.is_empty() { "(none)" } else { by }
        );
    }
    for (field, what) in [
        ("scheduled", "scheduled command"),
        ("timers", "process timer"),
    ] {
        for c in list(field) {
            println!(
                "  {what} {} {} on {}, due {}",
                c["commandId"].as_str().unwrap_or_default(),
                c["type"].as_str().unwrap_or_default(),
                c["aggregate"].as_str().unwrap_or_default(),
                c["deliverAt"]
            );
        }
    }
    for c in list("cases") {
        println!(
            "  running case {} of {} (tenant {}), last {}",
            c["case"].as_str().unwrap_or_default(),
            c["process"].as_str().unwrap_or_default(),
            c["tenant"].as_str().unwrap_or_default(),
            c["lastEvent"].as_str().unwrap_or_default()
        );
    }
    for p in list("processVersions") {
        println!(
            "  process {} version {} registered",
            p["process"].as_str().unwrap_or_default(),
            p["version"]
        );
    }
    Ok(true)
}

/// `kernable deployments drop`: with the kernel stopped (`<store> <deployment>`), or while it
/// runs through its local socket (`--socket <path> <deployment>`). Exit 0 dropped, 3 refused
/// (`serving`, `running`, `served_before`), 1 on other errors.
fn deployments_drop(args: &[&str]) -> Result<ExitCode> {
    let (mut force, mut json, mut socket, mut snapshots) = (false, false, None, None);
    let mut positional = Vec::new();
    let mut it = args.iter();
    while let Some(arg) = it.next() {
        match *arg {
            "--force" => force = true,
            "--json" => json = true,
            "--socket" => socket = Some(*it.next().ok_or("--socket needs a path")?),
            "--snapshots" => snapshots = Some(*it.next().ok_or("--snapshots needs a store")?),
            flag if flag.starts_with("--") => return Err(format!("unknown flag {flag}").into()),
            value => positional.push(value),
        }
    }
    let refused = |code: &str, message: &str| {
        if json {
            println!(
                "{}",
                serde_json::json!({ "error": code, "message": message })
            );
        } else {
            eprintln!("refused: {code}: {message}");
        }
        ExitCode::from(3)
    };
    let (dropped, deployment) = match (socket, positional.as_slice()) {
        (Some(socket), [deployment]) => {
            if snapshots.is_some() {
                return Err(
                    "--snapshots is for a stopped kernel; the running one knows its own".into(),
                );
            }
            let target = format!(
                "/api/deployments/drop?deployment={deployment}{}",
                if force { "&force=true" } else { "" }
            );
            let (status, body) = local_request(socket, "POST", &target)?;
            let answer: serde_json::Value = serde_json::from_slice(&body)
                .map_err(|_| format!("{socket}: {}", String::from_utf8_lossy(&body).trim()))?;
            match status {
                200 => (answer, *deployment),
                409 => {
                    return Ok(refused(
                        answer["error"].as_str().unwrap_or_default(),
                        answer["message"].as_str().unwrap_or_default(),
                    ));
                }
                _ => {
                    return Err(answer["message"]
                        .as_str()
                        .unwrap_or("the kernel refused the drop")
                        .into());
                }
            }
        }
        (None, [store_url, deployment]) => {
            if !config::valid_name(deployment) {
                return Err("a deployment has 1 to 128 letters, digits, `-`, `_` and `.`".into());
            }
            let store = kernable_store::open(store_url)?;
            let (services, served_before) =
                kernable_kernel::deployments::drop_state(store.as_ref(), deployment)?;
            if let Err(r) = kernable_kernel::deployments::may_drop(
                deployment,
                &services,
                None,
                served_before,
                force,
            ) {
                return Ok(refused(r.code, &r.message));
            }
            let snapshots_url =
                snapshots.map_or_else(|| config::snapshots_next_to(store_url), str::to_owned);
            let snapshots = kernable_store::snapshots::open(&snapshots_url)?;
            let (listeners, dropped) =
                kernable_kernel::deployments::drop(store.as_ref(), snapshots.as_ref(), deployment)?;
            (
                kernable_kernel::deployments::dropped_json(deployment, &listeners, dropped, force),
                *deployment,
            )
        }
        _ => {
            eprintln!("{USAGE}");
            return Ok(ExitCode::from(2));
        }
    };
    if json {
        println!("{}", serde_json::to_string_pretty(&dropped)?);
    } else {
        let names: Vec<&str> = dropped["readModels"]
            .as_array()
            .map(|a| a.iter().filter_map(|n| n.as_str()).collect())
            .unwrap_or_default();
        println!(
            "dropped deployment {deployment}: {} read model registrations{}, {} snapshots",
            names.len(),
            if names.is_empty() {
                String::new()
            } else {
                format!(" ({})", names.join(", "))
            },
            dropped["snapshots"]
        );
    }
    Ok(ExitCode::SUCCESS)
}

/// One HTTP request to a kernel's local socket (`--admin-socket`): the status and the body.
#[cfg(not(unix))]
fn local_request(socket: &str, _method: &str, _target: &str) -> Result<(u16, Vec<u8>)> {
    Err(
        format!("{socket}: the local socket (--admin-socket) is a Unix socket, not on this system")
            .into(),
    )
}

/// One HTTP request to a kernel's local socket (see above).
#[cfg(unix)]
fn local_request(socket: &str, method: &str, target: &str) -> Result<(u16, Vec<u8>)> {
    use std::io::Read;
    let mut conn = std::os::unix::net::UnixStream::connect(socket)
        .map_err(|e| format!("{socket}: {e} (is the kernel running with --admin-socket?)"))?;
    conn.set_read_timeout(Some(std::time::Duration::from_secs(60)))?;
    write!(
        conn,
        "{method} {target} HTTP/1.1\r\nHost: localhost\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
    )?;
    let mut response = Vec::new();
    conn.read_to_end(&mut response)?;
    let end = response
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .ok_or_else(|| format!("{socket}: not an HTTP answer"))?;
    let status = String::from_utf8_lossy(&response[..end])
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| format!("{socket}: not an HTTP answer"))?;
    Ok((status, response[end + 4..].to_vec()))
}

fn remove_listener(store: &str, name: &str) -> Result<bool> {
    let store = kernable_store::open(store)?;
    if !store.listeners()?.iter().any(|l| l.name == name) {
        println!("no listener {name}");
        return Ok(false);
    }
    store.save_listeners(&[ListenerRecord {
        name: name.to_owned(),
        removed: true,
        ..Default::default()
    }])?;
    println!("removed {name}");
    Ok(true)
}

async fn submit(addr: &str, key_path: &str, mut cmd: Command) -> Result<bool> {
    let key = signing::read_signing_key(key_path)?;
    cmd.client_sig = Some(signing::sign(&key, &signing::command_message(&cmd)));
    println!("command {}", cmd.command_id);
    let mut client = CommandServiceClient::new(connect(addr).await?)
        .max_decoding_message_size(MAX_MESSAGE_BYTES)
        .max_encoding_message_size(MAX_MESSAGE_BYTES);
    let mut request = tonic::Request::new(SubmitRequest {
        command: Some(cmd),
        protocol: kernable_core::PROTOCOL,
        ..Default::default()
    });
    with_key_grant(&mut request, key_path)?;
    match client.submit(request).await?.into_inner().outcome {
        Some(Outcome::Committed(c)) => {
            for e in c.events {
                let payload = String::from_utf8_lossy(&e.payload);
                println!(
                    "committed #{} v{} {} {payload}",
                    e.global_position, e.version, e.event_type
                );
            }
            if !c.settled {
                println!("not settled: some listeners have not processed the events yet");
            }
            Ok(true)
        }
        Some(Outcome::Rejected(r)) => {
            println!("rejected {}: {}", r.code, r.message);
            Ok(false)
        }
        Some(Outcome::Accepted(_)) | None => Ok(false),
    }
}

fn random_id() -> String {
    let mut bytes = [0u8; 16];
    getrandom::fill(&mut bytes).expect("OS randomness unavailable");
    hex::encode(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_banner_names_where_the_kernel_keeps_what() {
        let root = signing::key_id(&signing::generate_key().verifying_key());
        let args = [
            "--root",
            &root,
            "--metrics-listen",
            "127.0.0.1:9233",
            "--ui-listen",
            "127.0.0.1:7234",
        ];
        let config = Config::from_args(&args, |_| None).unwrap();
        let banner = banner(&config, true, "/tmp/demo");
        assert!(banner.contains("|____/"), "{banner}");
        assert!(banner.contains(&format!("» {}", env!("CARGO_PKG_VERSION"))));
        for line in [
            " » Working Directory..... /tmp/demo",
            " » Listen................ 127.0.0.1:7233 (plain TCP, this machine only)",
            " » Event Store........... sqlite - kernable.db",
            " » Snapshot Store........ sqlite - kernable-snapshots.db",
            " » Data Store............ file - data",
            " » Cache Store........... memory",
            " » Keys.................. root ",
            " » Vault................. sqlite - vault.db",
            " » Metrics............... 127.0.0.1:9233",
            " » UI.................... http://127.0.0.1:7234",
            " » Mode.................. development (--dev)",
        ] {
            assert!(banner.contains(line), "{line:?} missing in\n{banner}");
        }
    }
}

# Security, organizations and tokens

## What kernable Cloud holds

| What | Where | Readable by kernable |
|---|---|---|
| Your account: email, name, password hash, second factors | the customer service, in its vault | yes, to sign you in |
| Organizations, members, roles, projects, CI tokens (their hashes) | the customer service | yes |
| The sealed copies of your writers | relays in the EU | no: positions, hashes and sizes only |
| Their backups, seven days | object storage in the EU | no |
| Usage: bytes stored, bytes sent to readers | the control point | yes, to bill it |

Your code, your services and your kernels' stores are never at kernable Cloud.

## Keys you hold

- **Your root key**: offline, with you. It grants every other key of your kernels.
- **The copy key**, one per partition: made on your writer's machine, with its pusher and your
  readers. The pusher hands it to a reader your root key granted `copy=<copy>`, sealed to that
  reader's own key; kernable carries the sealed key and can never open it. Or you keep it by hand
  (`copy-key-handover = false`).
- **Each instance's own key**: made on its machine. kernable Cloud knows only its public half,
  with its role and state for the partition (active, stopped, revoked).

kernable signs only what concerns its own side: the settings of managed nodes (a fixed list,
never keys, grants or secrets) and the documents of your account.

## Signing in

Registration is by invitation. Sign-in takes a password with a second factor (an authenticator
app or a passkey), a passkey alone, or GitHub for an account that linked it. The console keeps its
session in cookies scripts cannot read, accepted only from the console itself.

## Region

kernable Cloud, every copy and every backup are in the EU.

## Ending

Deleting an organization keeps it 30 days, restorable; then its copies and their backups are deleted. Your
data stays in your own kernels. Billing records are kept as tax law requires.

## Reporting a problem

Write to the address in your invitation's mail. Please do not open public issues for anything
that could affect other customers.

## Organizations, members and tokens

Every account has a personal organization. Open more for your company or your projects:

```sh
kernable cloud organizations create acme "Acme"
```

### Roles

| Role | May |
|---|---|
| **owner** | everything: the terms, the payment method, deleting the organization, inviting owners |
| **admin** | members, invitations, CI tokens, projects |
| **developer** | work with projects |
| **viewer** | read |

Owners act only with a second factor. An organization's owners can require one of every member:

```sh
kernable cloud organizations two-factor acme on
```

### Members

```sh
kernable cloud members --organization acme invite ada@example.com --role developer
kernable cloud members --organization acme role <identity> admin
kernable cloud members --organization acme remove <identity>
```

The invitation goes out by mail. Someone without an account makes one while accepting it; they
get a personal organization of their own too.

### Tokens for CI

A token is a role in one organization, maybe for one project only, never an owner's. It is shown once:

```sh
kernable cloud tokens --organization acme create ci --role developer --project shop --expires 90
```

CI sets `KERNABLE_CLOUD_TOKEN` to it. Revoke it with `kernable cloud tokens --organization acme revoke <id>`.

### Audit log

Every change in an organization is recorded with who made it: members invited, joining, their roles
changed or removed, CI tokens created and revoked, projects created, partitions linked and
unlinked, join tokens made, the terms, the second-factor rule, deletion and restore. Admins and
owners read it in the console, on the organization's page, or with:

```sh
kernable cloud audit --organization acme
# 2026-11-18T09:12:03Z  ada@example.com  member.invited     bob@example.com  developer
# 2026-11-18T09:40:51Z  bob@example.com  member.joined
# 2026-11-18T10:02:17Z  ci               partition.linked   shop.eu          pushers 3f9a1c0e77b2; roots 81c2d4e5f6a7
```

A CI token's changes name the token by its label. Entries are kept as long as the organization, and
nobody, kernable included, changes or removes one. Reads are not recorded, nor are the
operators' actions on kernable's own servers: those are in kernable's own audit log.

### Deleting an organization

```sh
kernable cloud organizations delete acme
```

The organization is suspended at once and kept 30 days, during which `kernable cloud organizations restore acme`
brings it back. After that, its projects' copies and their backups are deleted. Your data stays
where it always was: in your own kernels.

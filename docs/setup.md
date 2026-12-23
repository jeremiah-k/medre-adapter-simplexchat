# SimpleX Chat transport setup

The SimpleX Chat adapter bridges allowlisted active groups and accepted direct
conversations through the official Python client and an owned native worker.
Groups are the primary qualified workflow. Each instance uses a dedicated
profile. This guide is the adapter-owned setup reference: prerequisites,
provisioning, configuration, verification, options, and troubleshooting.
Complete copy-and-edit bridge files pairing SimpleX Chat with Meshtastic,
MeshCore, Bitchat, LXMF, Matrix, and Chatmail live in
[bridge configuration examples](../examples/README.md); each names the
SimpleX instance `simplexchat_bridge`.

## Before you begin

- Stop MEDRE before profile commands. MEDRE commands exclusively lock the
  profile and must not race a running relay; a surviving native worker keeps
  the lock until it exits. Unrelated SimpleX clients do not honor this lock
  and must not open the profile concurrently. The profile is dedicated to one
  adapter instance and one active native user.
- Pick one `--adapter` ID and, when overriding storage, one
  `--database-prefix`. Use the same selection for setup and runtime. The
  command examples below use `sx`; the shipped bridge example files use
  `simplexchat_bridge`.
- The official SDK downloads its native library on first initialization;
  `libs_dir` selects an existing official native library directory instead.
  Adapter CI qualifies Linux x86-64; other SDK platforms need their own
  validation.
- The private-link export commands require POSIX file permissions; they
  reject non-POSIX platforms before native mutation.

Install MEDRE and the adapter in the same persistent tool environment
(`uv tool install medre`, then `medre adapters install simplexchat`). For a
locked deployment project, add both distributions to the project and prefix
commands with `uv run --locked`; the standalone `medre-simplexchat` entry
point takes the same arguments in that environment. See
[installation](https://github.com/jeremiah-k/medre/blob/main/docs/ops/install.md).

## Set up

Provisioning always contacts the native service; initialization is explicit
and starting MEDRE does not silently create a SimpleX identity.
`medre config native --transport simplexchat --adapter-id sx --output native-setup.yaml` renders this journey informationally on cores with the
typed setup-guidance seam; the render writes no file and never provisions
this transport — use the `medre adapter simplexchat` commands below. The
commands use `--adapter sx` as an **example** instance: replace
that value consistently with the actual configured adapter ID before running
commands, and see
[adapter maintenance](dev/adapter-maintenance.md) for the seam contract.

### Provision the profile

```bash
medre adapter simplexchat init --adapter sx --name 'MEDRE bridge'
medre adapter simplexchat join --adapter sx
medre adapter simplexchat groups --adapter sx --json
```

`init` creates the private bot profile and its active native user. `join`
prompts for a private contact or group connection link without echoing it;
use `--link-stdin` for automation. A requested connection is persisted, and
the command keeps native networking active for up to `--wait-seconds` (60 by
default); the remote peer may need to approve.

Connection observation is separate from active group membership. Inspect
`groups`, then accept an invited group explicitly:

```bash
medre adapter simplexchat accept-group --adapter sx --group-id 7
medre adapter simplexchat contacts --adapter sx --json
```

Use `connect --adapter sx` to resume pending native connections for a
bounded interval; the remote peer may need to approve.
`create-group --adapter sx --name 'Bridge room'` creates a bot-owned group.
Initialization and membership changes are explicit operator actions; native
admission policy is configured and verified separately if approval is
required — these commands do not enforce it.

### Originate connections (optional)

The profile can also originate connections. `create-address --adapter sx
--out PATH` creates or retains the profile's contact address and sets
auto-accept using the bot's normal profile (not a business address); it does
not reject incognito remote peers. `create-link --adapter sx --group-id ID
--out PATH` creates or exports the existing member-role invitation for a
local group reported by `groups`; existing links with another role are
refused, not changed. The `address_created` and `group_link_created` result
fields indicate whether a new native link was created, not whether export
succeeded on a prior invocation.

Both export commands require POSIX owner-only file permissions; use an
operator-controlled output directory on a filesystem that enforces them. The
command writes a fresh `0600` file and atomically replaces the destination
entry, including a symlink entry without following its target; it does not
modify an existing inode, even one with other hard links or open readers.

Link material is never printed. If export fails after native creation,
correct `--out` and repeat the same command against the same profile and
group; the existing link is retained. An interrupted process may leave an
owner-only temporary file in the output directory; treat it as private too.

Peers complete the connection while `connect --adapter sx` keeps native
networking active, and group-link joins may complete without a separate
approval step.

### Configure profile-local conversations

Save a private `connections.yaml` with discovered IDs:

```yaml
runtime:
  adapter_start_timeout_seconds: 120
adapters:
  simplexchat:
    sx:
      user_id: 1
      chats: [group:7, contact:3]
      origin_label: SimpleX Chat
routes: {}
```

Routes use exact strings such as `"group:7"` and `"contact:3"`. Both sides of
a routed conversation must be allowlisted: ordinary active groups and
accepted active contacts are supported; private group support conversations
are excluded. IDs belong to this profile and are not global SimpleX
identities. The default profile prefix is
`{state}/adapters/{adapter-id}/simplexchat/profile`; for the `sx` example it
is `{state}/adapters/sx/simplexchat/profile`. Use the same `--adapter` and
any `--database-prefix` override during setup and runtime. After saving YAML,
`--config connections.yaml --adapter sx` selects its profile and environment
overrides.

`database_prefix` and `state_dir` override private storage; on Linux,
`native_cache_dir` controls the SDK cache through XDG, and other systems use
the SDK's platform cache; `libs_dir` selects an existing official native
library directory on any supported platform. For an encrypted profile, set
the key with `MEDRE_ADAPTER__SX__DATABASE_KEY` rather than placing it in
YAML or arguments.

This example configures only one adapter. A bridge needs two enabled adapter
instances with explicit route legs: add the second instance first (see
[Verify](#verify)), then build the routes with `medre config bridge`.

The bridge examples linked at the top of this guide carry
`runtime.adapter_start_timeout_seconds: 120` for the native session's
startup budget.

## Verify

Confirm the installed adapter and the saved configuration resolve:

```bash
medre adapters check --config connections.yaml
```

`medre config bridge` refuses a file with fewer than two enabled adapter
instances, so create the second instance first. For a provider that
declares a native setup form, answer its prompts and it writes the merged
private file:

```bash
medre config native --transport PROVIDER --adapter-id NEW_ID --config connections.yaml --output connections-2.yaml
```

Entered values, including secrets, are stored in the private output file;
`connections.yaml` is left unchanged. For a provider without a native form,
copy `connections.yaml` to the new file and add that instance's connection
block under `adapters:` by hand. Confirm the file holding both instances
resolves, then build and inspect the bridge:

```bash
medre adapters check --config connections-2.yaml
medre config bridge --config connections-2.yaml --output bridge.yaml
medre config check --config bridge.yaml
medre routes plan --config bridge.yaml
medre run --config bridge.yaml
```

`medre config check` and `medre routes plan` are offline checks; they do not
prove native acceptance or recipient delivery.

### Ownership, recovery, and evidence

First use baselines native history. Restart recovery walks retained history
and admits missing messages through durable checkpoints; large profiles can
need additional startup time. The example allows 120 seconds for the full
adapter start because the native session's default `startup_timeout_seconds`
is 90; increase the runtime budget as needed for retained history and keep it
above the adapter's own session budget.

Read each result at its true evidence level:

- `groups` and `contacts` print the profile's native listings. A connection
  observation does not establish group membership; accept an invited group
  with `accept-group` before routing it, and use `connect` again when a
  request stays pending.
- Group, member, and contact IDs are local to this dedicated profile; they
  are not global SimpleX identities.
- `create-address` and `create-link` prove local native state only. The
  written link is the capability to connect, so keep its owner-only file
  private. A group-link join may be accepted automatically; inspect native
  membership and admission policy independently. Creating or exporting a
  link is not relay acceptance, delivery, or read evidence.
- A successful outbound handoff confirms the native local queue, not remote
  delivery. An uncertain reservation requires inspection rather than blind
  resubmission. Local health describes the local native session, not peer
  reachability.

Text attribution, native quote replies, and thread text fallbacks are
supported: a reply uses a native quote when the retained parent is verified
in the active profile, and falls back to readable inline text when no usable
parent exists, subject to destination text budgets and normal delivery
authority. File transfers are supported in both directions under the runtime
attachment policy; edits, deletions, reactions, typing, and puppeting are
unsupported. Independent group receipts have separate qualification from
direct-contact and worker-death recovery.

## Options

| Key                       | Default                                             | What it changes                                            | When to touch it                                       |
| ------------------------- | --------------------------------------------------- | ---------------------------------------------------------- | ------------------------------------------------------ |
| `user_id`                 | `1`                                                 | Which native user of the profile is used                   | Multi-user profiles                                    |
| `chats`                   | empty                                               | Allowlisted `group:ID` / `contact:ID` conversations routed | Every bridged conversation; discovered IDs only        |
| `database_prefix`         | `{state}/adapters/{adapter-id}/simplexchat/profile` | Native profile database location                           | Custom state layouts; keep setup and runtime identical |
| `database_key`            | empty                                               | Encryption key for an encrypted profile; sensitive         | Encrypted profiles, via the environment override       |
| `state_dir`               | resolved state directory                            | Base directory for adapter state                           | Custom state layouts                                   |
| `native_cache_dir`        | adapter default                                     | Native library cache location                              | Non-standard installs                                  |
| `libs_dir`                | SDK default                                         | Existing native library installation                       | Offline or preinstalled libraries                      |
| `command_timeout_seconds` | `30.0`                                              | Bound per native command                                   | Slow hosts                                             |
| `startup_timeout_seconds` | `90.0`                                              | Native session start budget                                | Large retained history                                 |
| `poll_interval_seconds`   | `1.0`                                               | Interval between inbound polls                             | Latency versus load                                    |
| `max_text_bytes`          | `16384`                                             | UTF-8 byte budget for rendered outbound text               | Destination text budgets                               |
| `origin_label`            | empty                                               | Prefix identifying this origin on the other side           | Labeling in mixed bridges                              |
| `relay_prefix`            | unset (composed attribution)                        | Custom rendering template for relayed text                 | Custom presentation                                    |

The `runtime.adapter_start_timeout_seconds` value bounds the whole adapter
start; raise it together with `startup_timeout_seconds` for large profiles.

The `relay_prefix` default (`None`) does not disable attribution: the
renderer composes MEDRE's shared attribution prefix —
`[origin-code] sender/origin-label: ` for messages relayed from another
transport (the origin code names the source transport, and the
`/origin-label` segment is omitted when no label resolved) and `sender: `
for same-transport or unknown sources. An explicit empty string suppresses
the prefix, and a custom template replaces the composed default using the
shared attribution placeholders (for example `{sender}`, `{origin_label}`).

## Troubleshooting

Stop MEDRE before profile commands. A surviving native worker retains
ownership until it exits; leader exit alone does not release the profile.
Unrelated SimpleX clients do not honor MEDRE's lock and must not open the
profile concurrently. Back up the native profile, ownership sidecar, adapter
ledgers, and core storage together — see
[stopped-state snapshots](https://github.com/jeremiah-k/medre/blob/main/docs/ops/stopped-state-snapshots.md).
Native history deleted or expired before restart recovery cannot be
reconstructed. Delivery, recovery, and metadata-projection behavior are
described in the README's
[Delivery and recovery](../README.md#delivery-and-recovery) section.

## Reference

- [stopped-state snapshots](https://github.com/jeremiah-k/medre/blob/main/docs/ops/stopped-state-snapshots.md) — coherent backup procedure.
- The core [transport profile](https://github.com/jeremiah-k/medre/blob/main/docs/spec/transport-profiles/simplexchat.md) and this adapter's
  [configuration schema](schemas/config.schema.json).
- [Guided configuration](https://github.com/jeremiah-k/medre/blob/main/docs/ops/guided-configuration.md) — the route builder used to connect
  two adapters.
- The [adapter contract](spec/simplexchat.md) and
  [native reply qualification record](evidence/native-reply-boundaries-sdk-7.1.3-2026-11-16/README.md).

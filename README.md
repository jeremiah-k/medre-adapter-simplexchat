# medre-adapter-simplexchat

The SimpleX Chat adapter for [MEDRE](https://github.com/jeremiah-k/medre).

Use the [setup guide](docs/setup.md) for the setup and verification sequence,
and the [bridge configuration examples](examples/README.md) for complete
copy-and-edit bridge files pairing this adapter with Meshtastic, MeshCore,
Bitchat, LXMF, Matrix, and Chatmail.

## Install

Use [uv](https://docs.astral.sh/uv/getting-started/installation/) to install
MEDRE and this adapter in the same persistent tool environment:

```bash
uv tool install medre
medre adapters install simplexchat
```

The adapter pins the released official
[simplex-chat Python client](https://github.com/simplex-chat/simplex-chat/tree/stable/packages/simplex-chat-python)
at the manifest pin. Group chat is the primary workflow. Its native library is
downloaded on first initialization; no separate CLI daemon or unofficial
wrapper is needed. The SDK supports Linux, macOS and Windows on its published
architectures; CI qualifies Linux x86-64. The private-link export commands
require POSIX file permissions; they reject non-POSIX platforms before native
mutation. This restriction does not change the other commands. This adapter's
code is MIT licensed. The official SDK and native library carry their own
AGPL-3.0 license.

On Windows, run the printed uv installation command after MEDRE exits. Use
`medre adapter simplexchat` for profile commands. The standalone
`medre-simplexchat` entry point remains available in activated project
environments with the same arguments.

For a persistent bridge, prefer one locked uv project: add `medre` and
`medre-adapter-simplexchat` to the project and run commands with
`uv run --locked`, keeping the committed lock for reproducible deployments.
For Git development sources, select immutable revisions; existing saved Git
requests and catalogs retain their sources. See the
[adapter installation guide](https://github.com/jeremiah-k/medre/blob/main/docs/ops/adapter-installation.md).

## Set up

Setup proceeds in stages: prerequisites, explicit provisioning commands, then
configuration and verification. Stop MEDRE before profile commands: MEDRE
commands exclusively lock the profile and must not race a running relay. Pick
one `--adapter` ID and reuse the same selection for setup and runtime; the
command examples below use `sx`, and the shipped bridge example files use
`simplexchat_bridge`.

Provisioning always contacts the native service; initialization is explicit
and starting MEDRE does not silently create a SimpleX identity. `medre config
native` renders this journey informationally on cores with the typed
setup-guidance seam; it never provisions this transport — use the
`medre adapter simplexchat` commands, and see
[adapter maintenance](docs/dev/adapter-maintenance.md) for the seam contract.
`medre config native` displays instructions only; it does not substitute IDs,
provision accounts, or create a bridge.

```bash
medre adapter simplexchat init --adapter sx --name 'MEDRE bridge'
medre adapter simplexchat join --adapter sx
medre adapter simplexchat groups --adapter sx --json
medre adapter simplexchat accept-group --adapter sx --group-id 7
```

The profile can also originate connections (`create-address`, `create-link`)
and create its own groups; profile results prove local native state at their
own evidence levels — a linked contact is not an independently witnessed
delivery, and nothing above proves a peer received a message. See
[Delivery and recovery](#delivery-and-recovery) for behavior, and the
[setup guide](docs/setup.md) for every step, its evidence level, the
`connections.yaml` configuration, bridge verification, the options table, and
troubleshooting.

Complete bridge files pairing SimpleX Chat with the mesh, off-grid, and
privacy transports live in [bridge configuration
examples](examples/README.md); copy one into a private file and replace its
placeholder conversation IDs with values discovered from your profile.

## Delivery and recovery

Text is rendered with MEDRE's relay attribution. When the official client
supplies a peer's profile, the peer-declared display name (then full name)
leads the attribution prefix; the local word-pair alias and the scoped sender
identity remain the fallbacks, and missing or non-printable names degrade
without invention.

The codec also captures the SDK's native facts in the versioned namespace:
the shared stable member ID (an additional identifier alongside the scoped
sender identity) and role for group members, per-item signature-verification
verdicts, and mention/link flags. The explicit `public_facts` allowlist
(`msg_verified`, `member_role`) crosses into another transport's relay
context; the rest of the namespace stays out of the `off`, `minimal`, and
`safe` metadata export modes, but an operator-selected explicit `full`
metadata export embeds the whole namespace and can disclose the member ID.

Replies use destination-bound native quotes when the retained parent is
verified in the active profile and conversation. Missing, deleted or
mismatched parents retain readable fallback.

Native file transfers ride the same worker session as text: incoming files
are accepted under the runtime attachment policy (`attachments.enabled`),
completed transfers are decoded with their verified bytes, and retained
files are sent back through the same policy on delivery. Threads remain fallback; edits, deletions,
reactions, typing, and puppeting are not advertised. Received control items,
sent echoes, blocked members, live partial messages, and private support
chats are excluded.

The first successful scan establishes a baseline without replaying existing
history. Restart recovery walks every retained history page using native
pagination and a local ledger of processed IDs.

Group history is timestamp ordered: late messages can have higher IDs and
earlier positions. Recovery admits missing items in oldest-page-first order
without assuming increasing IDs.

Each baseline page commits its IDs in one transaction. Recovery must not stop
at a fully retained page: older pages can still contain unseen, backdated
messages.

Startup cost and retained ID storage grow with native history; for large
profiles, allow additional startup time and monitor profile growth.

Live events use a native buffer bounded to 256 items and 1 MiB. Overflow
stops the adapter; restart recovery reads retained messages from the native
profile.

Admission refusals retain the pending event for retry. Stable canonical IDs
let core deduplicate an admission repeated across a crash.

Native history deleted or expired before recovery cannot be reconstructed.
Back up the profile, ownership sidecar, MEDRE state, and adapter ledgers
together; do not reuse these ledgers for a reset native profile.

Outbound acceptance confirms only the native **local queue**, not remote
delivery. An exact confirmed attempt can return its stored native reference
without sending again.

A conflicting attempt, uncertain native outcome, or different attempt for the
same outbox requires inspection of the native profile; the adapter refuses a
blind resubmission. If the session rejects a send _before any command is
written_, the unsent reservation is released and core can retry. A native
rejection after submission is not proof of no handoff and remains uncertain.

Health describes the local native session, not peer reachability.

## Development

Register arbitrary checkout paths with `medre dev`; sibling directories are not
required:

```bash
medre dev sync --project /path/to/medre --sources /path/to/dev-sources.yaml \
  --editable simplexchat=/path/to/medre-adapter-simplexchat simplexchat
```

The explicit source catalog can contain:

```yaml
adapters:
  simplexchat: medre-adapter-simplexchat @ git+https://github.com/jeremiah-k/medre-adapter-simplexchat.git@main
```

Add `--sdk` to install the native dependency. See `medre dev --help` for workspace
selection and dependency options. CI checks
this adapter against core `main`, resolved once per run, recording both revisions.
Keep `MEDRE_CORE_REF` unset. Its manual `core_ref`
input qualifies a candidate core revision without committing temporary branch pins.
See [contributing](CONTRIBUTING.md) for the shared Trunk quality gate and
uv-based editable development workflow; maintainer material — the
setup-guidance seam contract — lives in
[adapter maintenance](docs/dev/adapter-maintenance.md).

Run tests from a development environment containing core and this adapter:

```bash
uv sync --project ../medre --locked --extra dev
uv run --project ../medre --no-sync medre dev sync --project ../medre --no-sdk simplexchat --editable simplexchat=.
uv run --project ../medre --no-sync medre dev test --project ../medre --editable simplexchat=. simplexchat -- -q
```

For native SDK contracts, explicitly replace the SDK-free selection:

```bash
uv run --project ../medre --no-sync medre dev sync --project ../medre --sdk simplexchat --editable simplexchat=.
uv run --project ../medre --no-sync medre dev test --project ../medre --editable simplexchat=. simplexchat -- -m "simplexchat_sdk and not local_integration and not soak and not live and not hardware and not docker"
```

The default suite uses deterministic SDK boundaries and real subprocess ownership
tests. The opt-in SDK tier creates a disposable native profile and self-owned group
and proves local queue acceptance. It does not prove remote message receipt.
Independent-profile group routing and adding SimpleX to the native all-adapter
campaign require a separate live qualification run.

The [adapter contract](docs/spec/simplexchat.md) and
[configuration schema](docs/schemas/config.schema.json) describe the runtime
boundaries and versioned metadata projection.

Native reply qualification is recorded in the [boundary follow-up](docs/evidence/native-reply-boundaries-sdk-7.1.3-2026-11-16/README.md).

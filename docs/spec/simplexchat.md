# SimpleX adapter contract

## Native ownership

The provider uses the released official Python SDK inside one owned worker
process per dedicated SQLite profile. It MUST refuse simultaneous MEDRE ownership
of that profile. A profile MUST exist before runtime startup; only the explicit
profile CLI creates an identity. The configured active user MUST match the native
active user. Runtime discovery and SDK-free fakes MUST NOT initialize libsimplex.

Shutdown bounds the close request, stdin drain, process reap, and stdout drain.
POSIX native descendants that remain in the worker's process group MUST keep
profile ownership fenced after its leader exits. A reaped leader's numeric PID
MUST NOT be signalled again: that PID may have been reused by an unrelated
group. Failed descendant cleanup is reported for an explicit retry instead
of releasing the lease. Startup and shutdown MUST serialize the subprocess
creation boundary; a cancelled spawn cannot leave a worker without a lease.
Timeout and cancellation retain uncertain outbound claims.

## Conversations and ingress

Allowlisted channels use group:ID or contact:ID. IDs are profile-local positive
int64 values. Active ordinary groups and active accepted contacts are eligible;
private member-support conversations are excluded. Native references and sender
identities MUST include the profile and user scope.

Only complete unedited received text and eligible completed file transfers are
canonical message history: a received carrier whose transfer completed decodes
as a `message.file` event — the caption is the message text and the descriptor
names the transfer, admitted with its retained bytes or as an explicit
unavailable descriptor when policy refuses the fetch. Native sent items,
unfinished file carriers (invitations and in-flight transfers), controls,
blocked or locally hidden group members, and partial live messages MUST NOT
enter the canonical stream. The invitation exclusion is consumptive rather
than absolute: a policy-disabled or over-budget invitation admits once as a
descriptor-only `message.file` event carrying the stable reason
(`policy_disabled` / `oversized`) and marks the native record processed, so
the completed transfer behind it never admits a second time. Metadata exports
only the versioned public projection described by the native namespace schema.

Remote chat-item mutations decode into canonical mutation events beside created
history. A `chatItemUpdated` row whose `CIMeta.itemEdited` is set decodes as
`message.edited` carrying the updated text and the version row's
`itemVersionTs` timestamp, and a live remote `chatItemsDeleted` row
(`byUser=False`, content `rcvMsgContent` or `rcvModerated`, `itemDeleted` type
`deleted`) decodes as `message.deleted` carrying the deletion's `deletedTs`
(or `CIMeta.updatedAt` when absent); each carries exactly one scoped
`edit`/`delete` relation referencing the original item's native reference, with
no fabricated target binding and no reply relation from the mutation row. Local
deletions (`byUser=True`), `blocked` and `blockedByAdmin` rows, ID-only
`groupChatItemsDeleted` events, and delivery-status updates stay outside the
canonical stream. Moderation-at-creation rows (`newChatItems` carrying
`rcvModerated` content and an `itemDeleted` `moderated` marker) stay outside
the canonical stream through transport enforcement: the feed forwards received
`newChatItems` rows only with `rcvMsgContent`, and a moderation marked before
or at arrival rides `chatItemsDeleted` with a post-state row shape-identical
to a moderation of a long-standing item, so moderated post-states stay out of
the live deletion path by their marker too — the row-level decode cannot
distinguish prior visibility, and moderation deletions of previously admitted
items recover through restart history instead. Mutation rows reuse the
created item's native ID, so processed
mutations are retained in a revision-keyed mutation ledger — one final revision
for deletions, and `edited:v{version_id}` for edits, keyed on the item's latest
native `chat_item_versions` id because the client bumps `chat_items.updated_at`
on reads and that stamp is unusable as an identity. The revision and the edit
body resolve together from one snapshot: the worker's typed `/_get item info`
read (active user, conversation, exact item) returns a `verified` reply shaped
to the newest (max-id) version row, and that row's `msgContent` is the edit
body source — validated with the
same plain-text and byte-budget rules as feed content, so a non-text version
never decodes as `message.edited` — while the feed or history row supplies
only identity, direction, sender metadata and policy gates; a stale row text
can never key or decode under a fresher version. An `absent` outcome — the
store's `chatItemNotFound` verdict, or a verified item that is now deleted or
moderated with no version rows left — is terminal for ingress: the stale edit
row is dropped with a warning and a diagnostic evidence counter instead of
pinning the retry loop. An `unverified` outcome — failed read, identity mismatch, malformed version
rows, a version body without a string `type` discriminator, a text-typed
version without a string `text` field, a session deadline,
or an unreadable result line on the lookup — leaves the edited row retryable, never a
fallback to the `updatedAt` stamp; the same unverified raise during restart
recovery defers the row without aborting startup, and the same failure in
live ingress degrades that one edit while the native owner keeps running.
The session reader fails an oversized or unparseable result line's in-flight
command recoverably and keeps the worker alive; the pinned SDK's
`/_get item info` read exposes no response-size limit or paging, so the
lookup relies on that containment instead of a cap, with the one recorded
exception (2026-12-19 owner ruling): the worker serializes the itemVersions
reply to the newest version row alone, so a long version history never
reaches the pipe. The resolved version key
and body persist in the mutation ledger before the first admission attempt
and retire in the sealing transaction, so a failed admission — including one
that survives a restart — retries the same revision and canonical UUID even
when the native store has advanced the item past it; a newer edit remains a
distinct revision recovered later. The revision seals in the
same ledger transaction that consumes the item ID, keeping the
created-admission ledger intact: the original `message.created` is never
duplicated or backfilled, replays across restarts stay idempotent, and failed
mutation admission remains retryable with the same canonical UUID. The
created-admission ledger records only items whose `message.created` decoded
and admitted to core — baseline-suppressed rows and codec-excluded arrivals
(link previews, files) stay processed IDs without one. Restart
discovery re-enters edit-shaped history rows so a new version id on an
already-admitted item is recovered through the same comparison, and undecodable
mutation rows (non-text edits, local-visibility deletion states) are consumed
without fabricated events under their resolved revision.

The codec captures the SDK-supplied facts that schema declares: peer-declared
profile `displayName` and `fullName`, the shared protocol `memberId` and
`memberRole` for group conversations, the item's `msgVerified` verdict, and the
`userMention`/`hasLink` flags. Each fact is present only when the SDK supplies a
valid value; missing profile fields degrade to the local display name and scoped
identity rather than an invented name. `msgVerified` maps onto the canonical
`transport.signature_valid` slot: `verified` is `True`, `sigMissing` is `False`,
and signed-without-key stays unknown. The `memberId` is the protocol's shared
member identity, not key material; `groupInfo` key material is never captured.
The shared `memberId` is an additional stable identifier alongside the scoped
local member identity already used for the canonical sender identity, not a
replacement for it. `member_id` is retained in the native namespace and excluded
from the bounded public projections: it never enters the explicit `public_facts`
allowlist (`msg_verified`, `member_role`) that core may carry as
`bridge_context.source.native_facts`, and core's metadata builder omits the
native namespace under its `off`, `minimal`, and `safe` export modes. Explicit
`full` metadata export embeds the whole native namespace, so selecting it can
disclose `member_id` when this transport's events relay to another transport's
metadata carrier.

First use baselines retained history and seals the mutation revisions the
history already carries — the fixed `deleted` revision for deletion-shaped
rows and the resolved `edited:v{N}` for edit-shaped rows, leaving any revision
it cannot seal for later discovery — so the first restart does not replay the
baseline's mutation history as unseen, and establishes the mutation ledger's
boundary. A checkpoint that predates the ledger establishes the same boundary
through an upgrade pass on its first start under the ledger: the revisions
the history already carries are sealed without admission, because an empty
mutation table is no evidence that an edit-shaped row is new, and an
unverified lookup defers the boundary to the next restart; edits made after
the boundary replay under their resolved revisions. A created row the
retained-ID ledger never admitted is new input even under that pass — the
old deployment recorded everything it scanned — so the pass schedules its
page and the establishing replay admits it through the batch with its
created evidence while the page's mutations stay sealed boundary state. The
carried decision survives an edit that lands between the scheduling read and
the replay read: the now-edit-shaped row resolves its newest body and admits
as the created message the walk scheduled, with its resolved body and
original creation timestamp. Restart recovery walks every native page,
retains page anchors rather than offline payload history, and re-reads missing
pages oldest first; every re-read page re-classifies its rows under the same
attribution gate, so work the native controller applies between the
scheduling read and the replay read cannot admit an actorless deletion. A
`before` anchor the store no longer holds — a hard deletion removed the
anchor row between two reads — answers with a typed missing-anchor outcome
that carries the newest page, and the replay re-derives its walk from that
page with retained-ID and revision dedup, bounded at the first page the
discovery pass would not have scheduled; deeper rows re-enter the next
restart's discovery under freshly derived anchors instead of aborting
startup. The replacement walk derives page anchors only and re-reads each
bounded page oldest-first, and the restart's replay ends there: surviving
scheduled pages re-enter the next restart's discovery, so no admitted row
lands after newer work within one restart. Plain `deleted` history rows carry no actor — a local
hide and a remote delete are indistinguishable — so restart recovery skips
them with a recorded evidence counter instead of fabricating `message.deleted`;
a `moderated` history deletion recovers only when its `byGroupMember.memberId`
differs from the conversation's own `membership.memberId` (the one
attributable case) and the item is already in the created-admission ledger:
the client also stores moderation-at-arrival rows whose history shape is
indistinguishable from a later moderation of a visible item, and the ledger
is the prior-visibility evidence a history row cannot carry — everything
else skips and seals, and `blocked`/`blockedByAdmin` rows stay excluded. The
live `chatItemsDeleted` (`byUser=False`) path admits plain `deleted`
post-states; moderated post-states stay out of live ingress, and moderation
deletions of previously admitted items recover through restart history. Group
history order MUST NOT be treated as increasing native
item-ID order. Core admission precedes processed-ID persistence; failure leaves
the item retryable with the same canonical UUID. Recovered ID writes are batched
per page. Both native state and the processed-ID ledger are required for recovery.

Live buffering is bounded to 256 records and 1 MiB of serialized payload. Overflow
MUST stop the native stream for recovery rather than overwrite evidence. The
adapter's combined live-admission buffer carries the same record bound on its
own side of the drain, and exceeding it stops the native stream for recovery
the same way. Native
history that expires or is deleted before recovery cannot be reconstructed;
offline remote deletions of admitted items are likewise unrecoverable from
history, because without the live deletion event their rows are
indistinguishable from local ones and are skipped.

## Outbound handoff

Rendering uses plain text with relay attribution and explicit reply/thread
fallbacks. The adapter MUST validate channel, payload type, text budget, and exact
attempt provenance before sending. A reservation is durable before native send.
Only a refusal proven to precede command submission may release that reservation.
A contained read-only lookup whose deadline passes keeps the owner alive for
its retry, but the owner's serial command loop may still be blocked inside
that native read; while the retired command's late reply is possible, the
session refuses new non-contained commands before submission, so a send
queued behind a stalled native read can never stop the owner and strand an
uncertain reservation.

An accepted native item MUST match the selected conversation, sent direction,
and exact text. Its local queue reference is not evidence of remote receipt.
Exact confirmed attempts are idempotent. Uncertain outcomes or conflicting
provenance MUST NOT cause automatic resubmission.

The exact-text check refers to the bytes reserved before the first native send.
A renderer upgrade MUST NOT rewrite an accepted reservation or trigger another
native submission for the same provenance and conversation. Returning that
retained native ID MUST identify the result as reuse of an earlier handoff; it
MUST NOT claim that newly rendered text was submitted. An unconfirmed reservation
remains bound to its original bytes and MUST NOT authorize automatic resending.

## Configuration and capabilities

The configuration block schema describes fields nested below the adapter ID;
adapter_id is supplied by the outer mapping. Runtime validation additionally
checks int64 conversation IDs and finite timeout values. CLI environment overrides
select the same profile as the bridge. Discovery output escapes terminal controls
and keeps unknown native exception text private.

Text, direct/group conversations, native store-and-forward, native replies,
fallback threads and file transfers are advertised. Edits, reactions, deletions,
typing, read receipts, presence and puppeting are not advertised. Source-side mutation
decode changes no advertised destination capability: as a destination SimpleX
keeps edits and deletions `unsupported`, and core's relation-target binding gate
still suppresses unbound mutation deliveries. The bridge does not extend a
native platform's encryption guarantee across other transports.

Relay attribution prefers the peer-declared profile `displayName`, then
`fullName`, then the local display name, then the scoped sender identity, in
that order. Every candidate name must be printable on one line; invalid or
absent names fall through, and only SDK-supplied names are used. Shutdown
releases profile ownership only after its owned process is confirmed reaped. Failed or cancelled
cleanup MUST retain the lease and session reference, refuse further native calls,
and permit a serialized cleanup retry. A cancelled adapter task gather MUST
mark health failed before admitting further calls. Concurrent stops MUST share
one cleanup owner; a completed stop MUST NOT signal a stale process identifier.
Startup and shutdown MUST serialize ownership changes, including repeated
cancellation while subprocess creation is pending. On POSIX, an exited leader
MUST NOT be signalled through its retained process-group ID; a surviving group
MUST keep the profile fenced. Adapter health MUST report failed when native
shutdown remains incomplete. Restarting with the same handoff ledger preserves
accepted native message IDs without resubmission.

Failed CLI cleanup retains a strong session reference while the Python owner
remains alive. On non-Linux systems, process termination can still release the
profile lease before a surviving native descendant exits. Linux additionally
uses the inherited file-description guard described below. The guard protects
only workers that retain its descriptor; independent descendants that close it
still require separate qualification.

## Linux owner death and stopped-state inventory

On Linux the profile owner also holds a `flock` guard file at
`database_prefix + ".medre-owner.lock"`, and passes the guarded file descriptor
into the native worker. Release MUST close the owner's descriptor without
`LOCK_UN`; explicitly unlocking a shared file description would also revoke the
worker's fencing. The kernel retains the lock until the last holder closes it.
A surviving native worker therefore retains the file
lock even if the Python bridge terminates abruptly and SQLite's owner
transaction is released. A new MEDRE owner checks the same guard before
opening the native profile. Do not unlink or replace the lock file while
any native owner may be running. This protects the native worker process; an
SDK that independently spawns descendants and closes the inherited descriptor
still requires separate process-tree qualification. Other operating systems
retain the existing SQLite lease semantics without this Linux guarantee.

A stopped-state inventory must include both adapter-owned `handoffs.sqlite`
and `inbox.sqlite` in `state_dir`, the owner database at
`database_prefix + ".medre-owner.sqlite"`, the Linux guard file when present,
and **all** official SDK profile databases and identity-bearing files derived
from the installed SDK's `database_prefix`. The configured
`native_cache_dir` is the worker's `XDG_CACHE_HOME`; determine whether it
contains persistent identity material for that SDK version before omitting it.
Do not infer native database filenames or claim a coherent restore from only
the MEDRE ledgers. Stop the bridge and confirm its native process tree exited
before capture or restore; saved lock-file bytes do not transfer a live lock.

## Native health notifications

The provider MUST use the same retained native state for health probes and the
optional `AdapterContext.report_health` sink. Reports MUST describe settled
`healthy`, `degraded` or `failed` observations for the bound adapter. Startup and
stop MUST delimit the reporting lifetime; retired callbacks MUST NOT publish
for a replacement. Observer exceptions MUST NOT interrupt native operations,
release ownership, create receipts or authorize another send. Contexts without
the sink retain explicit-probe compatibility.

Successful local profile/event access establishes healthy native-owner state.
Admission failure MUST report degradation while retaining its existing retry
and native evidence. Native worker/profile failure MUST report failed health
without claiming profile ownership was released. Contact and group recipient
reachability MUST NOT be inferred from local profile liveness.

Startup and shutdown errors MUST propagate to the runtime lifecycle owner.
Native reporting MUST remain fenced during failed shutdown, and retained failed
health MUST remain available to explicit inspection. Reporting a lifecycle error
MUST NOT reopen a retired native callback lifetime or admit further sends.

## Stopped-state declarations

The plaintext-profile declaration MUST select both native databases, the
namespace database, handoff and inbox ledgers, and the profile guard inode.
Retained lock bytes MUST NOT be treated as live exclusion after restore.
An encrypted profile MUST refuse automatic planning until a coherent provider
export can preserve both its native identity and adapter journals. Reporting
zero files as a successful complete profile capture is not supported.

## Operator command namespace

The provider MUST contribute its profile commands under `medre adapter simplexchat`
through MEDRE's isolated CLI registration and dispatch hooks. Generic help MUST
remain SDK-free and MUST NOT open a native profile. The standalone
`medre-simplexchat` entry point MUST use the same parser definitions and execution
policy. Both paths MUST retain exit status, hidden secret input, profile locks,
native cleanup, and configuration/environment selection. Provisioning remains
an explicit operator action; runtime startup MUST NOT create an identity.

## Common diagnostic projection

Native and SDK-free adapters MUST expose the core common diagnostic keys.
`health` MUST match the same retained observation returned by `health_check`;
`mode` MUST distinguish `live` from `fake`. Legacy provider-specific keys MUST
remain available. Unobserved connection state, uncounted delivery failures,
and unavailable reconnect/error details MUST remain `None`, rather than
fabricated success, zero counts or inferred remote reachability. Cumulative
`reconnects` MUST NOT be relabeled as consecutive `reconnect_attempts`.

## Native quote qualification boundary

The pinned official SDK exposes `api_send_text_message(..., in_reply_to=ID)`
which serializes `quotedItemId` into a composed message. Contract tests also
exercise `api_send_messages` through native command serialization for direct
and group chat references. This is an SDK shape fact, not permission to use an untrusted canonical ID as a native item ID.
The scoped quote implementation below binds the reference and readable fallback
to the handoff ledger. Native reply qualification MUST include independently
observed native submission and recipient-side presentation. Stale, absent,
cross-chat, or cross-profile targets MUST retain readable fallback, never
switch to an unrelated local item. A crash after invoking the native API
MUST NOT cause a second send without independent proof of non-acceptance.

## Scoped outbound native quoted replies

The renderer MAY project a reply as a native quote candidate only when core
provides one unambiguous destination-bound `target_fact` for the same adapter
and channel and the relation identifies a stored canonical target. The native
owner MUST independently verify the active profile namespace, native user,
conversation and positive native item ID before the handoff reservation. After
sealing the candidate and fallback, it MUST verify the retained native parent
through `/_get item info`, matching the active user, conversation and exact item
ID and refusing deleted content. Missing, unavailable or mismatched parents
select the sealed fallback. A parent disappearing after this read can still
make native submission uncertain; a failed send MUST NOT be retried as plain text.

The existing handoff ledger stores quote reference and readable fallback in
one sealed request alongside provenance, channel and rendered text. An
unusable target before reservation selects the readable fallback; an already
reserved or uncertain handoff MUST NOT be silently rewritten or resubmitted.
An accepted handoff MUST be reused without rechecking an expired parent or
sending the message again. Cancellation during lookup retains the reservation;
a pre-write session refusal may release it under the existing handoff contract.
Legacy three-element text reservations remain valid. The official pinned SDK
transmits `quotedItemId` to the selected group/direct conversation. Native
queue acceptance does not prove an independently observed recipient quote.

`replies` is `native` based on the recorded peer campaign and
[boundary follow-up](../evidence/native-reply-boundaries-sdk-7.1.3-2026-11-16/README.md),
including quote rendering, profile restart and ambiguous submission. Missing or
unusable targets MUST retain readable fallback; uncertain reservations MUST
remain fenced. Threads remain `fallback`.

Use the [native peer qualification guide](../qualification/native-quoted-replies.md)
to prepare revision-bound recipient observations. Its metadata checker does not
replace independent native proof or promote the reply capability.

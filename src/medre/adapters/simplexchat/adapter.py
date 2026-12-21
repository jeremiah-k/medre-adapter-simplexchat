"""Durable group ingress and explicit native local-queue handoff semantics."""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import shutil
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any
from uuid import uuid4

import msgspec
from medre.core.contracts.adapter import (
    AdapterCapabilities,
    AdapterContext,
    AdapterContract,
    AdapterHandoffResult,
    AdapterInfo,
    AdapterPermanentError,
    AdapterRole,
    AdapterSendError,
)
from medre.core.events.attachments import (
    ATTACHMENT_PAYLOAD_KEY,
    attachment_descriptor_from_event_payload,
    declared_descriptor_from_event_payload,
)
from medre.core.ingress import (
    AttachmentTransferPermitTimeoutError,
    InboundAttachmentContent,
    IngressProvenance,
)
from medre.core.ingress.content import AttachmentContentUnavailableError
from medre.core.rendering.renderer import RenderingResult
from medre.core.supervision.diagnostic_contract import COMMON_DIAGNOSTIC_KEYS

from .codec import SimplexChatCodec, _event_timestamp, chat_channel
from .config import SimplexChatConfig, plain_text
from .session import (
    PreWriteCancellation,
    SessionError,
    SessionUnavailable,
    SimplexChatSession,
)
from .startup_info import build_startup_info
from .state import HandoffLedger, InboxLedger

CAPABILITIES = AdapterCapabilities(
    text=True,
    replies="native",
    threads="fallback",
    reactions="unsupported",
    edits="unsupported",
    deletes="unsupported",
    attachments=True,
    metadata_fields=False,
    store_and_forward=True,
    direct_messages=True,
    channels=True,
    identity_encryption=True,
    presence=False,
    topic_rooms=True,
)


def validate_payload(
    result: RenderingResult, config: SimplexChatConfig
) -> tuple[str, int, str, str | None, str | None]:
    payload = result.payload
    if result.target_adapter != config.adapter_id or not isinstance(payload, Mapping):
        raise AdapterPermanentError("Invalid SimpleX delivery target")
    try:
        kind, number = config.destination(result.target_channel)
    except ValueError:
        raise AdapterPermanentError("Unconfigured SimpleX conversation") from None
    text = payload.get("text")
    media = "attachment" in payload
    allowed = {
        "chat_type",
        "chat_id",
        "text",
        "reply_native_ref",
        "reply_fallback_text",
    }
    if media:
        # A media payload carries the retained descriptor; its caption may
        # be empty because the filename names the send.
        allowed.add("attachment")
    if (
        not {"chat_type", "chat_id", "text"} <= set(payload)
        or set(payload) - allowed
        or payload["chat_type"] != kind
        or type(payload["chat_id"]) is not int
        or payload["chat_id"] != number
        or not plain_text(text)
        or (not media and not text.strip())
        or len(text.encode()) > config.max_text_bytes
    ):
        raise AdapterPermanentError("Invalid SimpleX addressing or rendered text")
    if media:
        descriptor = attachment_descriptor_from_event_payload(payload)
        if descriptor is None or not descriptor.retained:
            reason = (
                descriptor.unavailable_reason
                if descriptor is not None
                else "not_retained"
            )
            raise AdapterPermanentError(f"attachment_unavailable:{reason}")
    reply_ref = payload.get("reply_native_ref")
    reply_fallback = payload.get("reply_fallback_text")
    if (reply_ref is None) != (reply_fallback is None):
        raise AdapterPermanentError("SimpleX reply target and fallback must be paired")
    if reply_ref is not None and (
        not plain_text(reply_ref)
        or not reply_ref
        or not plain_text(reply_fallback)
        or not reply_fallback.strip()
        or len(reply_fallback.encode("utf-8")) > config.max_text_bytes
    ):
        raise AdapterPermanentError("Invalid rendered SimpleX reply")
    return (
        kind,
        number,
        text,
        reply_ref if isinstance(reply_ref, str) else None,
        reply_fallback if isinstance(reply_fallback, str) else None,
    )


class NativeItemVersionUnavailable(RuntimeError):
    """A SimpleX item version lookup did not verify; the edited row stays retryable."""


class NativeAttachmentDeferred(RuntimeError):
    """A bounded-retry transient on the native file-transfer path.

    Raised for live records only: the record re-enters the drain queue
    behind its batch with its deferral holder, and past the shared bound
    the owning decision drops the invitation (acceptance never verified)
    or admits the completed transfer descriptor-only as ``fetch_exhausted``
    (the bytes were not obtainable this run). Recovered rows exhaust
    immediately instead — recovery replay is already the retry.
    """


@dataclass
class _EditResolution:
    """A resolved edit version kept with its pending live record.

    The live retry holds the feed row, not the admitted event, so the
    resolution rides with the record until admission and the ledger seal
    succeed: a failed admission retries the same resolved version — and
    the same canonical UUID — instead of re-resolving against a native
    store that may have advanced past it. An unverified lookup resolves
    nothing and is retried whole; ``deferrals`` counts the tail
    re-enqueues spent by one unverified record.
    """

    version_id: int | None = None
    version: Mapping[str, Any] | None = None
    deferrals: int = 0


# An unverified head edit re-enqueues behind its batch this many times
# before dropping with evidence. The native event queue keeps draining
# during the retries, and the bound keeps a lookup that never verifies
# from deferring the records behind the edit without end.
_UNVERIFIED_EDIT_DEFERRAL_LIMIT = 16
# Idle cycles between bounded staged-source sweeps during operation: the
# start sweep reclaims after restart discovery, and this cadence reclaims
# completed sends without waiting for the next restart.
_STAGED_SWEEP_SECONDS = 60.0
# One sweep pass visits at most this many rows within this many seconds:
# a backlog larger than the pass bound waits for later cycles instead of
# pinning the drain's event polling behind a long stretch of lookups.
_STAGED_SWEEP_MAX_ROWS = 32
_STAGED_SWEEP_MAX_SECONDS = 10.0
# A late contained read may still retire legitimately: its worker can
# stay blocked for up to one transfer timeout beyond the read's command
# deadline, so the drain waits several command timeouts plus one
# transfer timeout before giving up on the reply and stopping the owner
# for restart discovery.
_LATE_REPLY_GRACE_TIMEOUTS = 3
# The combined live-admission buffer's record bound. The native queue
# bounds its own memory at the same record count; the adapter's drain can
# outrun that guard, so the combined pending buffer carries the bound
# itself and restarts the owner through the permanent-failure path.
_PENDING_ADMISSION_LIMIT = 256


def _file_status(native_file: Any) -> str | None:
    """Return one CIFile's transfer status tag, or ``None`` when unshaped."""
    status = native_file.get("fileStatus") if isinstance(native_file, Mapping) else None
    if isinstance(status, Mapping):
        tag = status.get("type")
        return tag if isinstance(tag, str) else None
    return None


def _record_item_id(record: Any) -> int | None:
    """Read a live record's item id tolerantly; malformed rows read as None."""
    if not isinstance(record, Mapping):
        return None
    item = record.get("chatItem")
    meta = item.get("meta") if isinstance(item, Mapping) else None
    item_id = meta.get("itemId") if isinstance(meta, Mapping) else None
    return item_id if type(item_id) is int else None


# Received CIFile statuses that still precede their transfer's completion:
# the same chat item re-reads completed once the transfer lands, so rows in
# these states return unrecorded and the completion admits through the
# ordinary contains guard. Terminal failures (rcvError, rcvCancelled,
# rcvAborted, rcvWarning) never complete and stay consumed-suppressed.
_RCV_TRANSFER_IN_FLIGHT = frozenset({"rcvAccepted", "rcvTransfer"})


async def _release_after_read(
    read_task: asyncio.Future[Any],
    permit_cm: contextlib.AbstractAsyncContextManager[None],
) -> None:
    """Release one transfer permit only after its stalled read stops.

    ``wait_for`` cancellation does not stop an already-running read, so
    the deadline or a shutdown cancellation returns immediately while
    this reaper keeps the permit held until the actual read finishes.
    The concurrency limit therefore still counts the read that is still
    running, and no replacement read can start in its place.
    """
    try:
        await read_task
    except Exception:  # nosec B110 - the stalled result is discarded
        pass
    finally:
        await permit_cm.__aexit__(None, None, None)


async def _release_after_native_read(
    read_task: asyncio.Future[Any],
    permit_cm: contextlib.AbstractAsyncContextManager[None],
    session: Any,
) -> None:
    """Release one inbound-read permit only after the native read stops.

    The worker replies only after its read finishes, so a landed reply
    proves completion; a contained deadline instead retires the call
    while the worker can still be executing the read. The reaper awaits
    the read task, then holds the permit until the session's late awaits
    retire — every retired contained read's reply has landed or been
    lost — or until the worker is confirmed gone, whichever comes first.
    The wait is bounded two ways: the worker-side read deadline bounds a
    healthy worker's reply, and a worker whose late await never retires
    trips the drain's late-reply grace (`_late_reply_grace_seconds`,
    `_LATE_REPLY_GRACE_TIMEOUTS * command_timeout + transfer_timeout`),
    whose stuck-read path stops the session — `SimplexChatSession.stop`
    marks the session failed and terminates the process — which breaks
    this loop and releases the permit. The concurrency cap therefore
    keeps counting a read that is still executing without ever holding
    one indefinitely.
    """
    try:
        await read_task
    except Exception:  # nosec B110 - the stalled result is discarded
        pass
    try:
        while (
            session.late_awaits
            and not session.failed
            and (session.process is None or session.process.returncode is None)
        ):
            # The session's wake event fires on reader activity; the
            # short timeout keeps the poll bounded even without one, and
            # the worker-side read deadline bounds the whole wait.
            try:
                await asyncio.wait_for(asyncio.shield(session.wake.wait()), 0.05)
            except TimeoutError:
                pass
    finally:
        await permit_cm.__aexit__(None, None, None)


def _truncate_utf8(name: str, limit: int) -> str:
    """Cut *name* to at most *limit* UTF-8 bytes on a character boundary."""
    encoded = name.encode("utf-8")
    if len(encoded) <= limit:
        return name
    return encoded[:limit].decode("utf-8", errors="ignore")


_STAGED_BASENAME_MAX_BYTES = 200


def _staged_filename(descriptor_name: str | None) -> str:
    """Sanitize one descriptor filename into the staged basename.

    The pinned sender derives the recipient-visible name from the staged
    path's final component (``takeFileName``), so the basename must carry
    the descriptor's name without path separators or control characters.
    Filesystem components bound names by encoded bytes (255 on common
    systems), not characters, so the sanitized name is truncated at a
    character boundary inside that byte budget — a name the descriptor
    legitimately carried cannot make staging fail with ``ENAMETOOLONG``
    and pin every retry of the send. A retained descriptor may omit its
    filename; the native send still needs a basename, so absent or empty
    names take the stable fallback.
    """
    if not descriptor_name:
        return "attachment.bin"
    name = descriptor_name.replace("\\", "/").rsplit("/", 1)[-1]
    name = "".join(c if c.isalnum() or c in " .-_" else "_" for c in name)
    name = _truncate_utf8(name.strip(" ._"), _STAGED_BASENAME_MAX_BYTES)
    return name.strip(" ._") or "attachment.bin"


def _write_durable(path: Path, data: bytes) -> None:
    """Write *data* and flush it and its directory entries to storage.

    The staged source outlives the send: the native sender stores the
    path and reads the file from its background transfer worker, and an
    accepted handoff bars resubmission, so the staged bytes must survive
    a host crash the same way the accepted native state does. The file's
    contents and every directory entry that names them — the private
    staging directory, its `snd` parent, the `attachments` parent the
    first send creates, and the state directory rooting the tree — are
    synchronized before the path is recorded or handed to the native
    send; skipping a created level leaves the subtree reachable only
    through an unsynced entry.
    """
    with open(path, "wb") as file:
        file.write(data)
        file.flush()
        os.fsync(file.fileno())
    for directory in (
        path.parent,
        path.parent.parent,
        path.parent.parent.parent,
        path.parent.parent.parent.parent,
    ):
        descriptor = os.open(directory, os.O_RDONLY)
        try:
            os.fsync(descriptor)
        finally:
            os.close(descriptor)


class SimplexChatAdapter(AdapterContract):
    platform = "simplexchat"
    role = AdapterRole.HYBRID

    def __init__(
        self,
        config: SimplexChatConfig,
        *,
        session_factory: Callable[[SimplexChatConfig], SimplexChatSession] = (
            SimplexChatSession
        ),
    ) -> None:
        super().__init__()
        self.config = config.validate()
        self.adapter_id = config.adapter_id
        self._capabilities = replace(CAPABILITIES, max_text_bytes=config.max_text_bytes)
        self.ctx: AdapterContext | None = None
        self.session: SimplexChatSession | None = None
        self.codec: SimplexChatCodec | None = None
        self.ledger: HandoffLedger | None = None
        self.session_factory: Callable[[SimplexChatConfig], SimplexChatSession] = (
            session_factory
        )
        self.task: asyncio.Task[None] | None = None
        self.channels = set(config.chats)
        self.inbox: InboxLedger | None = None
        self.state = "unknown"
        self._health_epoch = 0
        self._health_active = False
        self._reported_health: str | None = None
        self.admission_failures = 0
        self.absent_edit_drops = 0
        self.unverified_edit_drops = 0
        self.recovery_deletion_skips = 0
        self.pending_edit_drops = 0
        self.inbound_attachment_retained = 0
        self.inbound_attachment_unavailable = 0
        self.inbound_scratch_cleanup_failures = 0
        self.inbound_attachment_deferred = 0
        self.outbound_attachment_transfers = 0
        self.outbound_staged_swept = 0
        self._next_staged_sweep = 0.0
        self._sweep_cursor = 0
        self._late_wait_since: float | None = None
        # Spill paths whose contained read abandoned them while the worker
        # may still have been executing: re-unlinked every cycle until the
        # session's late awaits retire, since the worker writes the spill
        # before its late reply arrives.
        self._spill_reclaims: set[str] = set()
        # Reads whose spill write may still land — the outer transfer
        # timeout can fire before the contained deadline retires the
        # command, while the session's late awaits are still empty. The
        # final narrowing pass waits for these writers to stop, since the
        # unlink of an absent file proves nothing about a write that may
        # still land.
        self._active_spill_reads: set[asyncio.Future[Any]] = set()
        # Reapers holding transfer permits past their waiter's deadline or
        # cancellation until the stalled read actually stops. Only a
        # strong set keeps them alive long enough to release.
        self._stalled_transfers: set[asyncio.Task[None]] = set()

    async def start(self, ctx: AdapterContext) -> None:
        if self.session is not None:
            raise RuntimeError("SimpleX adapter is started")
        if (
            not self.config.database_prefix
            or not self.config.state_dir
            or not self.config.chats
        ):
            raise AdapterPermanentError(
                "Configure a SimpleX profile, state directory, and conversations"
            )
        load = ctx.load_checkpoint
        if ctx.admit_inbound is None or load is None or ctx.commit_checkpoint is None:
            raise AdapterPermanentError(
                "SimpleX requires durable admission and checkpoint callbacks"
            )
        if not await asyncio.to_thread(
            Path(self.config.database_prefix + "_chat.db").is_file
        ):
            raise AdapterPermanentError(
                "SimpleX profile is missing; run medre adapter simplexchat init explicitly"
            )
        if ctx.adapter_id != self.adapter_id:
            raise AdapterPermanentError("SimpleX context adapter identity differs")
        self._health_epoch += 1
        health_epoch = self._health_epoch
        self._health_active = False
        self._reported_health = None
        self.ctx = ctx
        self._mark_started(ctx)
        self._set_state("starting")
        session = self.session_factory(self.config)
        self.session = session
        try:
            await session.start()
            lease = session.lease
            if lease is None:
                raise SessionError("SimpleX profile lease is unavailable")
            self.codec = SimplexChatCodec(self.config, lease.namespace)
            self.ledger = HandoffLedger(Path(self.config.state_dir) / "handoffs.sqlite")
            self.inbox = InboxLedger(
                Path(self.config.state_dir) / "inbox.sqlite", self.codec.profile
            )
            codec = self.codec
            inbox = self.inbox
            for channel in self.config.chats:
                checkpoint = await load(self._stream(channel))
                initialized = inbox.initialized(channel)
                if checkpoint is not None:
                    metadata = json.loads(checkpoint.metadata_json)
                    if (
                        metadata
                        != {"profile_id": self.codec.profile, "mode": "retained_ids_v1"}
                        or checkpoint.cursor != "initialized"
                        or not initialized
                    ):
                        raise AdapterPermanentError(
                            "SimpleX checkpoint or inbox differs from the native profile"
                        )
                # The official secondary controller enables history queries
                # without subscribing chats. Retained IDs also deduplicate any
                # native events interleaved with timestamp-ordered pagination.
                before: int | None = None
                anchors: set[int] = set()
                missed_pages: list[int | None] = []
                # The mutation ledger's boundary: a first-use baseline
                # establishes it together with the inbox; a checkpoint that
                # predates the ledger establishes it through this start's
                # boundary pass, so a revision the history already carried is
                # never replayed as new merely because the table is empty.
                establishing = not inbox.mutation_boundary(channel)
                boundary_deferrals = 0
                anchor_recovered = False
                # The upgrade pass carries each scheduled page's
                # created-admission decision to its replay read, keyed by
                # the same anchor the replay re-read names: an edit that
                # lands between the two reads must not silently drop the
                # creation the walk scheduled.
                missed_created: dict[int | None, set[int]] = {}
                while True:
                    info, rows, anchor_missing = await self._history(channel, before)
                    if anchor_missing:
                        if anchor_recovered:
                            raise AdapterPermanentError(
                                "SimpleX history anchors did not survive pagination"
                            )
                        # The store lost the `before` anchor row between two
                        # page reads. The typed outcome carries the newest
                        # page: rewalk from it under the same classification —
                        # retained IDs and sealed revisions deduplicate every
                        # re-read row — with a fresh anchor set, because the
                        # deletion shifted the page windows. A second loss in
                        # one walk is a store deleting anchors faster than
                        # pagination advances; startup refuses that.
                        anchor_recovered = True
                        anchors = set()
                        before = None
                    self._validate_conversation(info, channel)
                    if initialized and not establishing:
                        # Native history is chronological within a page, but
                        # pagination returns newest pages first. Preserve the
                        # cross-page order of recovered admissions.
                        # Edited rows reuse the created item's ID, so the
                        # retained-ID check alone cannot see the mutation;
                        # their replay safety is the mutation ledger, so
                        # every edit-shaped row re-enters the bounded replay
                        # for that comparison. Deletion-shaped rows do not:
                        # outside the live chatItemsDeleted stream their
                        # actor is unknowable, so admitting them would
                        # fabricate message.deleted for a local hide.
                        missed = []
                        skip_seals: list[tuple[int, str]] = []
                        for row in rows:
                            kind = codec.mutation_kind(row["meta"])
                            if kind == "deleted" and not self._recoverable_moderation(
                                inbox, channel, row["meta"], info
                            ):
                                self._record_history_deletion_skip(
                                    inbox,
                                    channel,
                                    row["meta"]["itemId"],
                                    skip_seals,
                                )
                                continue
                            if (
                                not inbox.contains(channel, row["meta"]["itemId"])
                                or kind is not None
                            ):
                                missed.append(row)
                        if skip_seals:
                            # Deliberately excluded rows seal with the page
                            # batch, not one synchronous commit per skip.
                            inbox.mutation_admitted_many(
                                channel, skip_seals, consume_item=False
                            )
                        if missed:
                            missed_pages.append(before)
                    elif initialized:
                        # Upgrade boundary pass: this channel's baseline
                        # predates the mutation ledger, so an empty table is
                        # no evidence that an edit-shaped row is new. Seal the
                        # revisions the history already carries without
                        # admitting them, exactly like a first-use baseline;
                        # only the deletions the attribution gate accepts
                        # would replay, and the created-admission ledger is
                        # empty before any admission, so none do here. A
                        # created row the retained-ID ledger never admitted is
                        # the opposite case: the old deployment recorded
                        # everything it scanned, so the row arrived after its
                        # last pass and the establishing replay below admits
                        # it as new input while the page's mutations stay
                        # sealed boundary state.
                        skip_seals: list[tuple[int, str]] = []
                        missed = []
                        page_created: set[int] = set()
                        for row in rows:
                            kind = codec.mutation_kind(row["meta"])
                            if kind == "deleted" and not self._recoverable_moderation(
                                inbox, channel, row["meta"], info
                            ):
                                self._record_history_deletion_skip(
                                    inbox,
                                    channel,
                                    row["meta"]["itemId"],
                                    skip_seals,
                                )
                                continue
                            if kind is None and not inbox.contains(
                                channel, row["meta"]["itemId"]
                            ):
                                missed.append(row)
                                page_created.add(row["meta"]["itemId"])
                                continue
                            if kind != "edited":
                                continue
                            if not codec.edit_eligible(info, row):
                                # Ineligible edit rows never trigger the
                                # version read; they stay unsealed and the
                                # next discovery rejects them again without
                                # native round trips.
                                continue
                            if (
                                inbox.pending_edit(channel, row["meta"]["itemId"])
                                is not None
                            ):
                                # Pending admissions take precedence over
                                # boundary sealing: sealing the stored
                                # revision would strand the durable
                                # resolution at the replay's revision guard
                                # forever, so the item stays unsealed and its
                                # row re-enters discovery once the boundary
                                # closes.
                                continue
                            try:
                                revision = await self._baseline_revision(
                                    channel, row["meta"]["itemId"]
                                )
                            except NativeItemVersionUnavailable:
                                # The boundary must not submit what it cannot
                                # seal: an unverified lookup defers the whole
                                # boundary to the next restart instead of
                                # marking the ledger established.
                                boundary_deferrals += 1
                                continue
                            if revision is not None:
                                skip_seals.append((row["meta"]["itemId"], revision))
                        if skip_seals:
                            inbox.mutation_admitted_many(
                                channel, skip_seals, consume_item=False
                            )
                        if missed:
                            missed_pages.append(before)
                            if page_created:
                                missed_created[before] = page_created
                    else:
                        # On first use the existing history is a baseline, not
                        # an ingress replay. Batch its durable ID writes and
                        # seal the mutation revisions the history already
                        # carries: the baseline records only admitted IDs
                        # otherwise, so the first restart would replay the
                        # entire baseline mutation history as unseen.
                        admitted_ids: list[int] = []
                        sealed: list[tuple[int, str]] = []
                        for row in rows:
                            meta = row["meta"]
                            item_id = meta["itemId"]
                            admitted_ids.append(item_id)
                            kind = codec.mutation_kind(meta)
                            if kind == "edited" and not codec.edit_eligible(info, row):
                                # Ineligible edit rows never trigger the
                                # version read; they stay unsealed and the
                                # next discovery rejects them again without
                                # native round trips.
                                continue
                            if kind == "deleted":
                                sealed.append((item_id, "deleted"))
                            elif kind == "edited":
                                try:
                                    revision = await self._baseline_revision(
                                        channel, item_id
                                    )
                                except NativeItemVersionUnavailable:
                                    # The deferral the other baseline callers
                                    # already take: the item id is among the
                                    # baseline's admitted IDs and the revision
                                    # stays unsealed, so the next restart's
                                    # discovery admits it under the boundary
                                    # contract instead of aborting the first
                                    # start.
                                    continue
                                if revision is not None:
                                    sealed.append((item_id, revision))
                        inbox.admitted_many(channel, admitted_ids)
                        inbox.mutation_admitted_many(
                            channel, sealed, consume_item=False
                        )
                    if len(rows) < 64:
                        break
                    before = rows[0]["meta"]["itemId"]
                    if before in anchors:
                        raise AdapterPermanentError(
                            "SimpleX history pagination did not advance"
                        )
                    anchors.add(before)
                # Do not stop at a fully retained page: backdated events may
                # exist in older pages with higher native IDs.
                for anchor in reversed(missed_pages):
                    # Retain only page anchors, not the entire offline payload
                    # history. Re-read one bounded page for oldest-first ingress.
                    page_info, missed, anchor_missing = await self._history(
                        channel, anchor
                    )
                    if anchor_missing:
                        self.ctx.logger.warning(
                            "simplexchat lost the history anchor %s in %s:"
                            " recovering with a bounded rescan",
                            anchor,
                            channel,
                        )
                        await self._rescan_missing_anchor(
                            channel, page_info, missed, establishing=establishing
                        )
                        # The rescan owns the surviving plan above its stop
                        # bound: it re-derived every page newer than the
                        # failed anchor and replayed them oldest-first, and
                        # pages older than it were already replayed. Ending
                        # the walk keeps one ordering decision — no admitted
                        # row lands after newer work this restart; anything
                        # the rescan's bound excluded re-enters the next
                        # restart's discovery under fresh anchors.
                        break
                    self._validate_conversation(page_info, channel)
                    await self._replay_page(
                        channel,
                        page_info,
                        missed,
                        establishing=establishing,
                        scheduled_created=missed_created.get(anchor),
                    )
                if not initialized:
                    # A first-use baseline is itself the mutation boundary:
                    # the revisions it could not seal stay for later
                    # discovery by the baseline contract.
                    inbox.establish_mutation_boundary(channel)
                elif establishing and not boundary_deferrals:
                    inbox.establish_mutation_boundary(channel)
                inbox.initialize(channel)
                await self._checkpoint(channel)
            await session.call("start")
            # Native reception only starts here, so the staged-source sweep
            # is the first reader after recovery: it walks the ledger, not
            # history, and one inconclusive page read keeps a file for the
            # next start.
            await self._sweep_staged_sends(session)
            # The start sweep owns the first reclaim; the run loop's idle
            # cycles continue from here on the bounded cadence.
            self._next_staged_sweep = time.monotonic() + _STAGED_SWEEP_SECONDS
            self._health_active = True
            self._set_state("healthy")
            self.task = asyncio.create_task(self._run())
            self.task.add_done_callback(
                lambda task: self._native_task_done(task, health_epoch)
            )
        except BaseException:
            await self.stop()
            self._set_state("failed")
            raise

    @staticmethod
    def _recoverable_moderation(
        inbox: InboxLedger,
        channel: str,
        meta: Mapping[str, Any],
        info: Mapping[str, Any],
        recovered_created: set[int] | None = None,
    ) -> bool:
        """Whether a history moderation deletion names a remote deleter of a
        previously visible item.

        A ``moderated`` marker carries ``byGroupMember``; the deletion is
        recoverable only when that member is not this profile's own
        membership — the one attributable case. The marker alone is no
        proof the item existed before moderation: the pinned client also
        stores moderation-at-arrival rows, created already marked when
        full delete is disabled and rewritten to the moderated content at
        creation when it is enabled, and their history shape is
        indistinguishable from a later moderation of a visible item. The
        created-admission ledger is the prior-visibility evidence a
        history row cannot carry, so the item must already be admitted
        there: the ledger records only items whose ``message.created``
        decoded and admitted to core, never baseline-suppressed rows or
        codec-excluded arrivals. ``recovered_created`` carries the
        admissions of the replay pass currently in flight, whose ledger
        writes batch at its page end.
        Plain, blocked and blockedByAdmin markers carry no actor, and
        missing either side stays unattributable.
        """
        marker = meta.get("itemDeleted")
        if not isinstance(marker, Mapping) or marker.get("type") != "moderated":
            return False
        group = info.get("groupInfo")
        membership = group.get("membership") if isinstance(group, Mapping) else None
        deleter = marker.get("byGroupMember")
        if not isinstance(deleter, Mapping) or not isinstance(membership, Mapping):
            return False
        deleter_id = deleter.get("memberId")
        local_id = membership.get("memberId")
        if not (
            isinstance(deleter_id, str)
            and bool(deleter_id)
            and isinstance(local_id, str)
            and bool(local_id)
            and deleter_id != local_id
        ):
            return False
        item_id = meta.get("itemId")
        return type(item_id) is int and (
            inbox.created_seen(channel, item_id)
            or (recovered_created is not None and item_id in recovered_created)
        )

    def _record_history_deletion_skip(
        self,
        inbox: InboxLedger,
        channel: str,
        item_id: int,
        seals: list[tuple[int, str]],
    ) -> None:
        """Evidence-count one history deletion the filter cannot attribute.

        The skip is counted immediately and sealed with its page's batch;
        later restarts see the recorded ``deleted`` revision and stay
        silent.
        """
        self._drop_pending_edit_on_deletion(inbox, channel, item_id)
        if inbox.mutation_seen(channel, item_id, "deleted"):
            return
        self.recovery_deletion_skips += 1
        self.ctx.logger.warning(
            "simplexchat recovery skipped the unattributable deletion of item"
            " %s in %s",
            item_id,
            channel,
        )
        seals.append((item_id, "deleted"))

    def _drop_pending_edit_on_deletion(
        self, inbox: InboxLedger, channel: str, item_id: int
    ) -> None:
        """Retire one deletion-shaped row's pending edit with evidence.

        A deletion-shaped row ends the item's unadmitted pending edit:
        admitted and unattributable deletions alike retire it, so no row
        survives to retry an edit body the deleted item can no longer
        carry. The drop is counted, surfaced in diagnostics and logged,
        never silent.
        """
        if inbox.pending_edit(channel, item_id) is None:
            return
        inbox.pending_edit_clear(channel, item_id)
        self.pending_edit_drops += 1
        self.ctx.logger.warning(
            "simplexchat dropped the pending edit of item %s in %s:"
            " the item's row is deletion-shaped",
            item_id,
            channel,
        )

    async def _replay_page(
        self,
        channel: str,
        page_info: Mapping[str, Any],
        rows: list[Mapping[str, Any]],
        *,
        establishing: bool,
        scheduled_created: set[int] | None = None,
    ) -> None:
        """Replay one recovered page's rows and commit its ledger writes.

        The controller can apply queued work between the read that
        scheduled the page and this re-read: every row re-classifies under
        the same gate, so a row that gained a deletion marker in between
        can neither admit an actorless deletion nor bypass attribution.
        Under an open upgrade boundary the page replays baseline-only:
        created rows admit through the batch with their created evidence,
        deletion rows seal without admitting exactly like a first-use
        baseline, and edit-shaped rows stay with the boundary pass that
        already sealed them — unless ``scheduled_created`` carries the
        walk's created decision for the item, in which case the edit that
        landed between the scheduling read and this one resolves the
        newest body and the row admits as the created message the walk
        scheduled it as.

        The page's seal retires the pending resolutions it admitted: each
        just-sealed edit re-resolves once so a newer unsealed native
        revision admits in the same restart, while an unverified lookup
        stays retryable through the next restart's discovery.
        """
        codec = self.codec
        inbox = self.inbox
        if codec is None or inbox is None:
            raise AdapterPermanentError("SimpleX ingress is not started")
        admitted: list[int] = []
        created_ids: list[int] = []
        sealed: list[tuple[int, str]] = []
        replay_created: set[int] = set()
        skips: list[tuple[int, str]] = []
        replay_rows: list[Mapping[str, Any]] = []
        sealed_pending: list[tuple[int, Mapping[str, Any]]] = []
        carried: set[int] = set()
        for row in rows:
            kind = codec.mutation_kind(row["meta"])
            if kind == "deleted":
                if not self._recoverable_moderation(
                    inbox, channel, row["meta"], page_info, replay_created
                ):
                    self._record_history_deletion_skip(
                        inbox, channel, row["meta"]["itemId"], skips
                    )
                    continue
                if establishing:
                    # A moderation the attribution gate accepts is still
                    # pre-boundary history: it seals without an event, and
                    # the closed boundary admits later deletions normally.
                    # A deletion-shaped row retires any pending edit with
                    # evidence here too, matching the live and replay paths.
                    self._drop_pending_edit_on_deletion(
                        inbox, channel, row["meta"]["itemId"]
                    )
                    if not inbox.mutation_seen(
                        channel, row["meta"]["itemId"], "deleted"
                    ):
                        skips.append((row["meta"]["itemId"], "deleted"))
                    continue
                replay_rows.append(row)
                continue
            if establishing and kind is not None:
                if (
                    scheduled_created is not None
                    and row["meta"]["itemId"] in scheduled_created
                ):
                    # The upgrade walk scheduled this item's creation; the
                    # store re-read edit-shaped after an edit landed between
                    # the scheduling read and this one. The carried decision
                    # resolves the newest body and admits the created
                    # message the walk scheduled instead of dropping it
                    # silently while the boundary closes.
                    carried.add(row["meta"]["itemId"])
                else:
                    # The boundary pass sealed the page's edit-shaped rows
                    # already; the establishing replay admits created rows
                    # only.
                    continue
            replay_rows.append(row)
        if skips:
            inbox.mutation_admitted_many(channel, skips, consume_item=False)
        for row in replay_rows:
            had_pending = (
                codec.mutation_kind(row["meta"]) == "edited"
                and inbox.pending_edit(channel, row["meta"]["itemId"]) is not None
            )
            try:
                item_id = await self._ingest(
                    page_info,
                    row,
                    "recovered",
                    checkpoint=False,
                    seals=sealed,
                    created_seals=created_ids,
                    carry_created=row["meta"]["itemId"] in carried,
                )
            except (NativeItemVersionUnavailable, NativeAttachmentDeferred):
                # An unverified lookup stays retryable, so the row
                # remains unsealed and the next restart's discovery
                # re-enters it. Startup must not abort on it.
                self.ctx.logger.warning(
                    "simplexchat deferred the edit of item %s in %s:"
                    " the version lookup did not verify",
                    row["meta"]["itemId"],
                    channel,
                )
                continue
            if item_id is not None:
                admitted.append(item_id)
                replay_created.update(created_ids)
                if had_pending:
                    sealed_pending.append((item_id, row))
        # Completed revisions and their consumed IDs seal in one
        # page transaction; a crash replays the page under the
        # same canonical UUIDs.
        inbox.admitted_many(channel, admitted, created=created_ids)
        inbox.mutation_admitted_many(channel, sealed, consume_item=True)
        # The page's seal retired the pending rows it admitted: a newer
        # unsealed native revision must not wait for the next restart, so
        # each just-sealed item re-resolves once here and admits under the
        # per-record transaction like live ingress. An unverified lookup
        # stays retryable through the next restart's discovery.
        for pending_item, pending_row in sealed_pending:
            try:
                await self._ingest(
                    page_info,
                    pending_row,
                    "recovered",
                    checkpoint=False,
                )
            except NativeItemVersionUnavailable:
                self.ctx.logger.warning(
                    "simplexchat deferred the edit of item %s in %s:"
                    " the version lookup did not verify",
                    pending_item,
                    channel,
                )
                continue

    def _rescan_schedulable(
        self,
        channel: str,
        rows: list[Mapping[str, Any]],
        *,
        info: Mapping[str, Any],
        establishing: bool,
    ) -> bool:
        """Whether the discovery pass would have scheduled this page.

        The rescan walk continues only through pages that carry
        recoverable work under the predicate the discovery walk scheduled
        them with: a created row the ledger never admitted, or — once the
        boundary is established — a mutation row, with deletion rows
        excluded exactly where discovery excludes them, when the
        attribution gate cannot call the deletion recoverable. A
        deletion-only page therefore ends the walk instead of sending it
        past the documented stop bound.
        """
        codec = self.codec
        inbox = self.inbox
        if codec is None or inbox is None:
            raise AdapterPermanentError("SimpleX ingress is not started")
        for row in rows:
            kind = codec.mutation_kind(row["meta"])
            if establishing:
                if kind is None and not inbox.contains(channel, row["meta"]["itemId"]):
                    return True
            elif kind is None:
                if not inbox.contains(channel, row["meta"]["itemId"]):
                    return True
            elif kind == "deleted" and not self._recoverable_moderation(
                inbox, channel, row["meta"], info
            ):
                continue
            else:
                return True
        return False

    async def _rescan_missing_anchor(
        self,
        channel: str,
        page_info: Mapping[str, Any],
        newest_rows: list[Mapping[str, Any]],
        *,
        establishing: bool,
    ) -> None:
        """Recover a replay page whose ``before`` anchor the store lost.

        A hard deletion removed the anchor row between the discovery read
        and the re-read, so the page's own anchor is unreadable. The typed
        outcome carries the newest page instead; the walk re-reads older
        pages from it while the retained-ID ledger and the sealed
        revisions deduplicate every known row, and stops at the first page
        the discovery pass would not have scheduled — deeper rows re-enter
        the next restart's discovery under freshly derived anchors, so the
        rescan never degrades into a catch-all history walk. A second
        missing anchor ends the walk the same way. The derived pages
        replay oldest-first, the cross-page order the discovery pass's own
        replay uses.

        The walk retains page anchors only, never the walked pages'
        payloads: it derives the replacement anchors first, then re-reads
        one bounded page at a time oldest-first and replays it before
        reading the next — the recovery contract the discovery replay
        already follows. A replacement page whose own anchor dies before
        its re-read logs the loss and defers to the next restart's
        discovery instead of reading past it.
        """
        # The walk derives the bounded replacement anchors first and the
        # replay re-reads the pages oldest-first, the same cross-page
        # order the discovery pass replays missed pages in: a page's own
        # admissions never influence another page's scheduling decision,
        # and an older page's created evidence is admitted before a newer
        # page replays against it.
        codec = self.codec
        inbox = self.inbox
        if codec is None or inbox is None:
            raise AdapterPermanentError("SimpleX ingress is not started")
        anchors: list[int | None] = []
        created_by_anchor: dict[int | None, set[int]] = {}
        rescan_anchors: set[int] = set()
        before: int | None = None
        while True:
            self._validate_conversation(page_info, channel)
            # Every page decides on the pre-replay ledger state, and the
            # discovery pass's own scheduling predicate bounds the walk.
            if not self._rescan_schedulable(
                channel, newest_rows, info=page_info, establishing=establishing
            ):
                break
            anchors.append(before)
            if establishing:
                created = {
                    row["meta"]["itemId"]
                    for row in newest_rows
                    if codec.mutation_kind(row["meta"]) is None
                    and not inbox.contains(channel, row["meta"]["itemId"])
                }
                if created:
                    created_by_anchor[before] = created
            if len(newest_rows) < 64:
                break
            before = newest_rows[0]["meta"]["itemId"]
            if before in rescan_anchors:
                break
            rescan_anchors.add(before)
            page_info, newest_rows, missing = await self._history(channel, before)
            if missing:
                break
        for anchor in reversed(anchors):
            page_info, rows, missing = await self._history(channel, anchor)
            if missing:
                self.ctx.logger.warning(
                    "simplexchat lost the rescan anchor %s in %s:"
                    " deferring its page to the next restart",
                    anchor,
                    channel,
                )
                continue
            self._validate_conversation(page_info, channel)
            await self._replay_page(
                channel,
                page_info,
                rows,
                establishing=establishing,
                scheduled_created=created_by_anchor.get(anchor),
            )

    async def _baseline_revision(self, channel: str, item_id: int) -> str | None:
        """Resolve one baseline edit row's revision without admitting it.

        The baseline and the upgrade boundary suppress events, so they only
        seal what the typed lookup resolves. An unverified lookup raises so
        the caller can distinguish a deferral (the boundary stays open, the
        row is never treated as new) from a terminally absent item, whose
        None return leaves nothing left to seal.
        """
        try:
            resolved = await self._latest_item_version(channel, item_id)
        except NativeItemVersionUnavailable:
            self.ctx.logger.warning(
                "simplexchat baseline left the edit of item %s in %s unsealed:"
                " the version lookup did not verify",
                item_id,
                channel,
            )
            raise
        if resolved is None:
            self.absent_edit_drops += 1
            self.ctx.logger.warning(
                "simplexchat baseline left the edit of item %s in %s unsealed:"
                " the native item is terminally absent",
                item_id,
                channel,
            )
            return None
        return f"edited:v{resolved[0]}"

    def _stream(self, channel: str) -> str:
        return f"simplexchat:{self.config.user_id}:{channel}"

    async def _checkpoint(self, channel: str) -> None:
        ctx = self.ctx
        codec = self.codec
        if ctx is None or codec is None or ctx.commit_checkpoint is None:
            raise AdapterPermanentError("SimpleX checkpoints are unavailable")
        await ctx.commit_checkpoint(
            self._stream(channel),
            "initialized",
            json.dumps({"profile_id": codec.profile, "mode": "retained_ids_v1"}),
        )

    def _validate_conversation(self, info: Mapping[str, Any], channel: str) -> None:
        if chat_channel(info) != channel:
            raise AdapterPermanentError(
                "SimpleX history returned a different conversation"
            )
        if info["type"] == "group":
            group = info["groupInfo"]
            membership = group.get("membership")
            scope = info.get("groupChatScope")
            if (
                not isinstance(membership, Mapping)
                or membership.get("memberStatus")
                not in {
                    "creator",
                    "connected",
                    "complete",
                }
                or (
                    scope is not None
                    and (not isinstance(scope, Mapping) or scope.get("type") != "main")
                )
            ):
                raise AdapterPermanentError(
                    "SimpleX requires an active ordinary group conversation"
                )
        elif (
            info["contact"].get("chatDeleted")
            or info["contact"].get("contactStatus") != "active"
        ):
            raise AdapterPermanentError("SimpleX contact is not active")

    async def _history(
        self, channel: str, before: int | None, *, count: int = 64
    ) -> tuple[Mapping[str, Any], list[Mapping[str, Any]], bool]:
        """Read one history page; a lost ``before`` anchor reports itself.

        The typed ``anchor_missing`` outcome carries the newest page: the
        store failed the anchor read because a hard deletion removed the
        anchor row, and the caller re-derives its walk from the page it
        receives. Any other malformed response stays a permanent error.
        """
        kind, number = self.config.destination(channel)
        session = self.session
        if session is None:
            raise SessionError("SimpleX session is unavailable")
        result = await session.call(
            "history", chat_type=kind, chat_id=number, before=before, count=count
        )
        if not isinstance(result, Mapping):
            raise AdapterPermanentError("Malformed SimpleX history response")
        anchor_missing = result.get("anchor") == "missing"
        if anchor_missing and before is None:
            raise AdapterPermanentError("Malformed SimpleX history response")
        if not isinstance(result.get("chatInfo"), Mapping) or not isinstance(
            result.get("chatItems"), list
        ):
            raise AdapterPermanentError("Malformed SimpleX history response")
        # Every surviving row is a Mapping: the ID validation below rejects
        # any page whose row count diverges from the Mapping-filtered IDs.
        rows: list[Mapping[str, Any]] = result["chatItems"]
        ids = [
            (
                row["meta"].get("itemId")
                if isinstance(row.get("meta"), Mapping)
                else None
            )
            for row in rows
            if isinstance(row, Mapping)
        ]
        if (
            len(ids) != len(rows)
            or any(type(number) is not int or number <= 0 for number in ids)
            or len(set(ids)) != len(ids)
            or len(rows) > count
        ):
            raise AdapterPermanentError("Malformed SimpleX history item IDs")
        chat_info: Mapping[str, Any] = result["chatInfo"]
        return chat_info, rows, anchor_missing

    async def _ingest(
        self,
        info: Mapping[str, Any],
        row: Mapping[str, Any],
        provenance: IngressProvenance,
        *,
        checkpoint: bool = True,
        edit: _EditResolution | None = None,
        seals: list[tuple[int, str]] | None = None,
        created_seals: list[int] | None = None,
        carry_created: bool = False,
    ) -> int | None:
        codec = self.codec
        inbox = self.inbox
        ctx = self.ctx
        if codec is None or inbox is None or ctx is None or ctx.admit_inbound is None:
            raise AdapterPermanentError("SimpleX ingress is not started")
        channel = chat_channel(info)
        if channel not in self.channels:
            return None
        self._validate_conversation(info, channel)
        created = False
        meta = row.get("meta")
        item_id = meta.get("itemId") if isinstance(meta, Mapping) else None
        if type(item_id) is not int or item_id <= 0:
            raise AdapterPermanentError("Malformed SimpleX event item ID")
        kind = codec.mutation_kind(meta) if isinstance(meta, Mapping) else None
        version: Mapping[str, Any] | None = None
        # A carried creation only applies to an edit-shaped row: the walk
        # scheduled the item as a new message and the store re-read it
        # edit-shaped before the replay.
        carry_created = carry_created and kind == "edited"
        if carry_created:
            # The recovery walk scheduled this item's creation and the
            # store re-read edit-shaped before the replay: resolve the
            # newest body and admit the created message the walk decided
            # this item was, with the same retryable outcome an
            # unresolved edit keeps. The eligibility gate matches the edit
            # path's: an ineligible row must not reach the version lookup,
            # whose unverified outcome would strand live admission behind
            # a row no version can fix.
            if not codec.edit_eligible(info, row):
                return None
            resolved = await self._latest_item_version(channel, item_id)
            if resolved is None:
                # Terminal absence ends the carried creation the way an
                # absent edit ends: no retry can resolve a body for it.
                self.absent_edit_drops += 1
                self.ctx.logger.warning(
                    "simplexchat dropped the carried creation of item %s in %s:"
                    " the native item is terminally absent",
                    item_id,
                    channel,
                )
                return None
            version_id, version = resolved
            # The carried row's replay safety is the created-admission
            # ledger, not the edit revision: the message admits as created
            # and the resolved body's own edit replays under its revision
            # in a later pass.
            revision = None
        elif kind == "edited":
            if not codec.edit_eligible(info, row):
                # Ineligible rows can never decode as message.edited, so
                # they must not reach the version lookup: an unverified
                # read would strand live admission behind a row no version
                # can fix. No read, no ledger write, no event.
                return None
            if edit is not None and edit.version_id is not None:
                # This record's resolution is already committed to the
                # attempt; re-resolving could advance it past the version
                # whose admission failed and change the canonical UUID.
                version_id, version = edit.version_id, edit.version
            else:
                pending = inbox.pending_edit(channel, item_id)
                if pending is not None and inbox.mutation_seen(
                    channel, item_id, f"edited:v{pending[0]}"
                ):
                    # The stored revision sealed elsewhere, so the row is
                    # stale: an attempt under it drops at the revision
                    # guard forever, restart included. Drop the row and
                    # resolve the native store afresh — a newer unsealed
                    # revision still admits.
                    inbox.pending_edit_clear(channel, item_id)
                    pending = None
                if pending is not None:
                    # A previous attempt resolved this edit and failed
                    # before its revision sealed: the durable resolution
                    # retries the same version — and canonical UUID —
                    # instead of advancing to a newer native revision.
                    version_id, version = pending
                    if edit is not None:
                        edit.version_id, edit.version = version_id, version
                else:
                    resolved = await self._latest_item_version(channel, item_id)
                    if resolved is None:
                        # Terminal absence is final: the native item is gone or its
                        # deleted/moderated row holds no version rows, so no retry
                        # can ever resolve this stale edit. Drop it with evidence
                        # instead of pinning the ingress loop on it forever.
                        self.absent_edit_drops += 1
                        self.ctx.logger.warning(
                            "simplexchat dropped the edit of item %s in %s: the native"
                            " item is terminally absent",
                            item_id,
                            channel,
                        )
                        return None
                    version_id, version = resolved
                    # A sealed revision never persists a pending row: the
                    # replay that follows it stays a silent no-op instead of
                    # leaving a poisoned row the next attempt drops at.
                    if inbox.mutation_seen(channel, item_id, f"edited:v{version_id}"):
                        return None
                    # The resolution commits durably before it reaches the
                    # record: a failed put retries the whole resolution
                    # with nothing committed and no admission attempted,
                    # and once the put lands, a failed admission — in this
                    # process or after a restart — retries this exact
                    # version, and only a sealed admission retires the
                    # holder.
                    inbox.pending_edit_put(channel, item_id, version_id, version)
                    if edit is not None:
                        edit.version_id, edit.version = version_id, version
            revision = f"edited:v{version_id}"
        elif kind == "deleted":
            # A deletion-shaped row retires the item's pending edit with
            # evidence, whether this row admits (a recovered moderation, a
            # live remote deletion) or skips sealing: the unadmitted edit
            # body is lost to the deletion either way, never stranded.
            self._drop_pending_edit_on_deletion(inbox, channel, item_id)
            revision = "deleted"
        else:
            revision = None
        native_file = row.get("file") if isinstance(row, Mapping) else None
        if (
            isinstance(native_file, Mapping)
            and _file_status(native_file) == "rcvInvitation"
        ):
            # One live decision per invitation: descriptor-only admission
            # when the runtime will not fetch it, otherwise an accepted
            # transfer whose completion arrives as its own record.
            # Recovered rows never trigger transfers and never admit, so a
            # later completed transfer admits cleanly under the same
            # canonical identity. A descriptor-only admission records its
            # consumed ID, so a redelivered invitation cannot admit twice.
            if inbox.contains(channel, item_id):
                return None
            if provenance != "live":
                return None
            return await self._admit_invitation(
                info, row, channel, item_id, native_file, edit
            )
        if (
            kind is None
            and isinstance(native_file, Mapping)
            and _file_status(native_file) in _RCV_TRANSFER_IN_FLIGHT
        ):
            # A created-shaped row whose transfer is still in flight: the
            # invitation decision does not apply and the codec rejects the
            # unfinished carrier, but the item re-reads completed once the
            # transfer lands. Return without recording or sealing so that
            # completion — live, or in a later recovery pass — passes the
            # contains guard instead of being suppressed by an ID this pass
            # never decoded. The first-use baseline keeps its own contract:
            # it records every scanned ID without consulting this path.
            return None
        if revision is not None:
            # Edited and deleted rows reuse the created item's ID, so their
            # replay safety is revision-scoped in the mutation ledger, and
            # edit revisions key on the item's monotonic native version id:
            # read bumps of chat_items.updated_at never manufacture one.
            if inbox.mutation_seen(channel, item_id, revision):
                return None
        elif inbox.contains(channel, item_id):
            return None
        if event := codec.decode(
            info, row, version=version, created_replay=carry_created
        ):
            attachment: InboundAttachmentContent | None = None
            discard: Path | None = None
            if event.event_kind == "message.file":
                event, attachment, discard = await self._prepare_inbound_attachment(
                    row, event, provenance, edit
                )
            await ctx.admit_inbound(event, provenance, attachment=attachment)
            if discard is not None:
                # The record is consumed: core owns the retained bytes,
                # and a terminal unavailable descriptor will never read
                # them. The at-rest native copy under the adapter's state
                # directory is scratch either way; a failed admission
                # leaves it in place for the replaying record. Removal is
                # best-effort: admission already succeeded, so a deletion
                # refusal must not skip the processed-ID write and strand
                # this record on the same failed unlink every retry — the
                # scratch file stays behind under the state directory.
                try:
                    await asyncio.to_thread(discard.unlink, True)
                except OSError as exc:
                    self.inbound_scratch_cleanup_failures += 1
                    if self.ctx is not None:
                        self.ctx.logger.warning(
                            "simplexchat kept receive scratch %s: %s", discard, exc
                        )
            if event.event_kind == "message.created" or carry_created:
                # Created-admission evidence: only a decoded, admitted
                # message.created proves prior visibility. Codec-excluded
                # rows and baseline-suppressed history stay processed IDs
                # without one, so their later moderation cannot fabricate a
                # deletion for an item core never received.
                if checkpoint:
                    created = True
                elif created_seals is not None:
                    created_seals.append(item_id)
        # If this write fails, core admission deduplicates the stable UUID
        # on retry. No admitted ID is recorded before successful admission.
        # A mutation both seals its revision and consumes the item ID in one
        # transaction (retiring the edit's pending resolution with it):
        # native IDs are monotonic per conversation, so no later row can
        # reintroduce the original message.created for it.
        if revision is not None:
            if seals is None:
                # Live ingress keeps the per-record transaction.
                inbox.mutation_admitted(channel, item_id, revision, consume_item=True)
            else:
                # Recovery batches completed revisions into one page
                # transaction; only rows whose admission succeeded join it.
                seals.append((item_id, revision))
        elif checkpoint:
            inbox.admitted(channel, item_id, created=created)
        return item_id

    # -- Inbound attachment acquisition --------------------------------------

    @staticmethod
    def _event_with_unavailable(event: Any, reason: str) -> Any:
        """Return a copy of *event* whose descriptor is explicitly unavailable."""
        descriptor = declared_descriptor_from_event_payload(event.payload)
        if descriptor is None:
            return event
        payload = {
            **event.payload,
            ATTACHMENT_PAYLOAD_KEY: descriptor.with_unavailable(reason).to_payload(),
        }
        return msgspec.structs.replace(event, payload=payload)

    def _attachment_dirs(self) -> tuple[Path, Path]:
        """Return the receive and spill scratch directories, created if needed."""
        root = Path(self.config.state_dir) / "attachments"
        rcv = root / "rcv"
        spill = root / "spill"
        for directory in (rcv, spill):
            directory.mkdir(mode=0o700, parents=True, exist_ok=True)
        return rcv, spill

    def _transfer_destination(self, item_id: int, file_id: Any) -> Path:
        """Return the deterministic receive path for one native file."""
        rcv, _ = self._attachment_dirs()
        return rcv / f"{item_id}-{file_id}"

    def _owned_receive_source(self, at_rest: Path) -> Path | None:
        """Keep the discard decision inside the adapter's receive scratch.

        Completed rows arrive with whatever at-rest path the native client
        recorded, and history replay re-reads rows accepted by other
        means — a profile the operator opened in the official client, or
        a receive scratch the configuration no longer names. Only a
        source inside this adapter's receive scratch was created by
        ``_transfer_destination``; anything else is disposable scratch to
        the transfer protocol but someone else's file on disk, so the
        admission proceeds and the unlink does not.
        """
        rcv, _ = self._attachment_dirs()
        try:
            owned = at_rest.resolve().is_relative_to(rcv.resolve())
        except OSError:
            return None
        return at_rest if owned else None

    def _reap_after_read(self, read_task: asyncio.Future[Any], permit_cm: Any) -> None:
        """Hand one held permit to a reaper until the actual load stops."""
        reaper = asyncio.ensure_future(_release_after_read(read_task, permit_cm))
        reaper.add_done_callback(self._stalled_transfers.discard)
        self._stalled_transfers.add(reaper)

    def _reap_after_native_read(
        self, read_task: asyncio.Future[Any], permit_cm: Any
    ) -> None:
        """Hand one held permit to a reaper until the native read retires."""
        reaper = asyncio.ensure_future(
            _release_after_native_read(read_task, permit_cm, self.session)
        )
        reaper.add_done_callback(self._stalled_transfers.discard)
        self._stalled_transfers.add(reaper)

    async def _narrow_spill_reclaims(self, session: SimplexChatSession) -> None:
        """Run the final unlink pass when no late write can still land.

        The worker writes its spill before replying, so every spill a
        retired contained read could write has landed once no late await
        remains and no tracked writer is still running; the pass then
        narrows the tracking set to the paths whose removal failed. A
        pass that runs while a writer or a late await remains keeps every
        tracked path for the next cycle instead.
        """
        if (
            self._spill_reclaims
            and not session.late_awaits
            and not self._active_spill_reads
        ):
            self._spill_reclaims = await asyncio.to_thread(self._unlink_spills)

    def _track_spill_writer(self, read_task: asyncio.Future[Any], spill: Path) -> None:
        """Track one spill whose writer may still land a late write.

        The timed-out or failed read stays registered until its task
        finishes, so the drain's narrowing passes cannot drop the path
        from tracking while the write that may land behind it is still
        possible.
        """
        self._spill_reclaims.add(str(spill))
        self._active_spill_reads.add(read_task)
        read_task.add_done_callback(self._active_spill_reads.discard)

    def _unlink_spills(self) -> set[str]:
        """Best-effort reclamation of spills a late worker write may create.

        Each path was already unlinked by the caller's own cleanup; this
        pass catches the write that landed afterwards. One unremovable
        path must not stop event draining, so per-entry failures stay
        local: the paths that could not be removed are returned and the
        tracking set keeps them for the next pass instead of dropping
        them.
        """
        failed: set[str] = set()
        for spill in sorted(self._spill_reclaims):
            try:
                Path(spill).unlink(True)
            except OSError:
                failed.add(spill)
        return failed

    async def _admit_invitation(
        self,
        info: Mapping[str, Any],
        row: Mapping[str, Any],
        channel: str,
        item_id: int,
        native_file: Mapping[str, Any],
        holder: _EditResolution | None,
    ) -> int | None:
        """Decide one live file invitation, then consume it.

        Policy-disabled and over-budget invitations admit descriptor-only
        with the stable reason — the runtime will never fetch this file, so
        the admission occupies the item exactly once. Within budget the
        transfer is accepted into a controlled destination and the row is
        consumed without admission: the completed transfer arrives as its
        own record and admits with bytes under the same canonical
        identity. Acceptance failures defer through the shared bound and
        drop the invitation past it, so a completed transfer can never
        collide with a descriptor-only twin.
        """
        codec = self.codec
        ctx = self.ctx
        inbox = self.inbox
        session = self.session
        if (
            codec is None
            or ctx is None
            or ctx.admit_inbound is None
            or inbox is None
            or session is None
        ):
            raise AdapterPermanentError("SimpleX ingress is not started")
        seam = ctx.attachments
        reason: str | None
        if seam is None or not seam.policy.enabled:
            reason = "policy_disabled"
        else:
            declared_size = native_file.get("fileSize")
            reason = (
                "oversized"
                if type(declared_size) is int
                and declared_size > seam.policy.max_attachment_bytes
                else None
            )
        if reason is not None:
            event = codec.decode(info, row, file_only_reason=reason)
            if event is None:
                return None
            self.inbound_attachment_unavailable += 1
            await ctx.admit_inbound(event, "live")
            # The descriptor-only admission consumes the native record, so
            # record its processed ID only after durable admission: a failed
            # admission stays retryable and a redelivered invitation cannot
            # admit a second time.
            inbox.admitted(channel, item_id)
            return item_id
        # Receipt-time eligibility: the completed transfer admits only if
        # this row decodes. The invitation row carries the same identity,
        # caption and sender-visibility gates the completed row will
        # present — a group member this profile does not render among
        # them — so a descriptor-shaped decode is the receipt check. A row
        # the codec will never admit must not create receive scratch its
        # completion pass would never clean: the invitation drops exactly
        # as its completion would. The reason only shapes the discarded
        # descriptor; the decode result itself is never admitted.
        if codec.decode(info, row, file_only_reason="not_retained") is None:
            return None
        file_id = native_file.get("fileId")
        destination = self._transfer_destination(item_id, file_id)
        try:
            outcome = await session.call(
                "receive_file",
                file_id=file_id,
                destination=str(destination),
            )
        except SessionError as exc:
            if (
                holder is not None
                and holder.deferrals < _UNVERIFIED_EDIT_DEFERRAL_LIMIT
            ):
                raise NativeAttachmentDeferred(
                    "SimpleX file acceptance did not complete"
                ) from exc
            self.inbound_attachment_unavailable += 1
            ctx.logger.warning(
                "simplexchat dropped the file invitation of item %s in %s:"
                " acceptance failed past %d deferrals",
                item_id,
                channel,
                _UNVERIFIED_EDIT_DEFERRAL_LIMIT,
            )
            return None
        reply = outcome.get("outcome") if isinstance(outcome, Mapping) else None
        if reply == "cancelled":
            self.inbound_attachment_unavailable += 1
            ctx.logger.warning(
                "simplexchat dropped the file invitation of item %s in %s:"
                " the sender cancelled the transfer",
                item_id,
                channel,
            )
            return None
        if reply != "accepted":
            # A failed acceptance — the native command erroring, or an
            # unexpected reply shape — is transient exactly like the
            # session-level failure above: the worker reports the typed
            # outcome instead of raising, so the same bounded deferral
            # retries it before the invitation drops past the bound.
            if (
                holder is not None
                and holder.deferrals < _UNVERIFIED_EDIT_DEFERRAL_LIMIT
            ):
                raise NativeAttachmentDeferred(
                    "SimpleX file acceptance did not complete"
                )
            self.inbound_attachment_unavailable += 1
            ctx.logger.warning(
                "simplexchat dropped the file invitation of item %s in %s:"
                " native acceptance stayed unconfirmed past %d deferrals",
                item_id,
                channel,
                _UNVERIFIED_EDIT_DEFERRAL_LIMIT,
            )
            return None
        return None

    async def _prepare_inbound_attachment(
        self,
        row: Mapping[str, Any],
        event: Any,
        provenance: IngressProvenance,
        holder: _EditResolution | None,
    ) -> tuple[Any, InboundAttachmentContent | None, Path | None]:
        """Decide and acquire inbound attachment bytes before admission.

        Returns the event to admit, the verified plaintext bytes when they
        were obtained, and the at-rest scratch path to discard once the
        admission landed: a retained admission and a terminal unavailable
        descriptor alike consume the record, so the at-rest native copy is
        scratch either way, while a failed admission keeps it for the
        replaying record. Zero bytes move until every gate
        passes: policy, durable admission, provenance, at-rest source
        shape, declared size. The read itself is bounded by one transfer
        permit, the policy deadline and one byte past the policy cap: the
        worker spills at most that window, so a lying declared size never
        walks a whole oversized file through the worker to be measured. A
        transient failure defers a live
        record through the shared bound and exhausts a recovered one
        immediately, since recovery replay is already the retry, while a
        gone-at-rest source terminates permanently as ``content_missing``
        instead of spending the bounded budget on a file that will not
        return.
        """
        seam = self.ctx.attachments if self.ctx is not None else None
        descriptor = declared_descriptor_from_event_payload(event.payload)
        if descriptor is None:
            return event, None, None
        native_file = row.get("file")
        source = (
            native_file.get("fileSource") if isinstance(native_file, Mapping) else None
        )
        source_path = source.get("filePath") if isinstance(source, Mapping) else None
        if not isinstance(source_path, str) or not source_path:
            self.inbound_attachment_unavailable += 1
            return self._event_with_unavailable(event, "malformed_source"), None, None
        # Every admission below consumes the record, terminal unavailable
        # descriptor included, so the at-rest native copy is scratch from
        # here on. A missing source has nothing left to discard — and a
        # source outside the adapter's receive scratch was never the
        # transfer's staged copy, so its record consumes without a
        # deletion.
        discard = self._owned_receive_source(Path(source_path))
        if seam is None or not seam.policy.enabled:
            self.inbound_attachment_unavailable += 1
            return (
                self._event_with_unavailable(event, "policy_disabled"),
                None,
                discard,
            )
        session = self.session
        if self.ctx is None or self.ctx.admit_inbound is None or session is None:
            self.inbound_attachment_unavailable += 1
            return self._event_with_unavailable(event, "not_retained"), None, discard
        if provenance == "history":
            self.inbound_attachment_unavailable += 1
            return (
                self._event_with_unavailable(event, "history_suppressed"),
                None,
                discard,
            )
        crypto = source.get("cryptoArgs") if isinstance(source, Mapping) else None
        file_key = file_nonce = None
        if isinstance(crypto, Mapping):
            key, nonce = crypto.get("fileKey"), crypto.get("fileNonce")
            if isinstance(key, str) and isinstance(nonce, str):
                file_key, file_nonce = key, nonce
        declared_size = descriptor.size_bytes
        max_bytes = seam.policy.max_attachment_bytes
        if declared_size is not None and declared_size > max_bytes:
            self.inbound_attachment_unavailable += 1
            return self._event_with_unavailable(event, "oversized"), None, discard
        timeout = float(seam.policy.transfer_timeout_seconds)
        _, spill_dir = self._attachment_dirs()
        spill = spill_dir / uuid4().hex
        permit_cm = seam.permits.acquire()
        held = False
        replied = False
        try:
            try:
                await permit_cm.__aenter__()
            except AttachmentTransferPermitTimeoutError as exc:
                return self._defer_or_exhaust(
                    event, holder, provenance, f"permit acquisition: {exc}", discard
                )
            held = True
            read_task = asyncio.ensure_future(
                session.call(
                    "read_file",
                    path=source_path,
                    spill=str(spill),
                    file_key=file_key,
                    file_nonce=file_nonce,
                    cap=max_bytes,
                    contained_deadline=True,
                )
            )
            try:
                reply = await asyncio.wait_for(
                    asyncio.shield(read_task), timeout=timeout
                )
                replied = True
            except TimeoutError:
                # The deadline cancels the waiter, not the read: the worker
                # stays inside the native read and writes its spill before
                # the late reply nobody waits for. The held permit joins a
                # reaper that releases it once the actual read stops, so
                # the cap keeps counting the stalled transfer, and the
                # spill path joins the reclaim set for the drain and stop
                # passes, which alone can retire it.
                held = False
                self._reap_after_native_read(read_task, permit_cm)
                self._track_spill_writer(read_task, spill)
                return self._defer_or_exhaust(
                    event, holder, provenance, "attachment transfer timed out", discard
                )
            except asyncio.CancelledError:
                # Shutdown cancellation also leaves the read running: hand
                # it the permit exactly as on deadline, then propagate.
                held = False
                self._reap_after_native_read(read_task, permit_cm)
                self._track_spill_writer(read_task, spill)
                raise
            outcome = reply.get("outcome") if isinstance(reply, Mapping) else None
            if outcome == "missing":
                # Gone at source: terminal, never retried.
                self.inbound_attachment_unavailable += 1
                return (
                    self._event_with_unavailable(event, "content_missing"),
                    None,
                    None,
                )
            if outcome != "verified":
                raise SessionError("SimpleX attachment read did not verify")
            read_size = reply.get("size")
            if type(read_size) is not int or read_size < 0:
                raise SessionError("SimpleX attachment read reply was malformed")
            if read_size > max_bytes:
                self.inbound_attachment_unavailable += 1
                return (
                    self._event_with_unavailable(event, "oversized"),
                    None,
                    discard,
                )
            data = await asyncio.to_thread(spill.read_bytes)
        except (SessionError, ValueError, OSError) as exc:
            self._track_spill_writer(read_task, spill)
            return self._defer_or_exhaust(
                event, holder, provenance, f"attachment read failed: {exc}", discard
            )
        finally:
            if held:
                # The worker replies only after the native read stops, so
                # a landed reply proves the read finished; a contained
                # deadline instead retires the call while the worker may
                # still be executing it. The permit then joins the reaper,
                # which releases it only once the session's late awaits
                # retire or the worker is confirmed gone.
                if replied:
                    await permit_cm.__aexit__(None, None, None)
                else:
                    held = False
                    self._reap_after_native_read(read_task, permit_cm)
            try:
                await asyncio.to_thread(spill.unlink, True)
            except OSError:
                # A spill whose removal failed joins the reclaim set: the
                # drain re-unlinks tracked paths every cycle, so the read
                # already admitted while the file cannot outlive the
                # adapter on a later pass — and a failed unlink here can
                # never mask the decision this fetch returned.
                self._spill_reclaims.add(str(spill))
        content = InboundAttachmentContent(data=data, declared_size=declared_size)
        self.inbound_attachment_retained += 1
        return event, content, discard

    def _defer_or_exhaust(
        self,
        event: Any,
        holder: _EditResolution | None,
        provenance: IngressProvenance,
        detail: str,
        discard: Path | None,
    ) -> tuple[Any, None, Path | None]:
        """Defer a transient fetch failure, or exhaust into fetch_exhausted.

        Recovered rows exhaust immediately: recovery replay is already the
        retry, so one failed local read admits the event descriptor-only
        instead of pinning startup on a file that never returns. Live
        records defer through the shared bounded holder first, and a
        deferral keeps the at-rest copy for the retrying record. An
        exhausted admission consumes the record, so it discards the
        receive scratch with it — unless that scratch is not the
        adapter's own, in which case ``discard`` is ``None`` and no
        deletion follows.
        """
        if (
            provenance != "recovered"
            and holder is not None
            and holder.deferrals < _UNVERIFIED_EDIT_DEFERRAL_LIMIT
        ):
            raise NativeAttachmentDeferred(
                f"SimpleX attachment fetch deferred: {detail}"
            )
        self.inbound_attachment_unavailable += 1
        if self.ctx is not None:
            self.ctx.logger.warning(
                "simplexchat admitted event %s without attachment bytes: %s",
                event.event_id,
                detail,
            )
        return self._event_with_unavailable(event, "fetch_exhausted"), None, discard

    async def _latest_item_version(
        self, channel: str, item_id: int
    ) -> tuple[int, Mapping[str, Any]] | None:
        """Resolve the item's latest native ``chat_item_versions`` row.

        Edit admission revisions key on this monotonic id and the edit body
        comes from the same row, so key and body must resolve from one
        snapshot: the worker's typed item-info read returns the verified
        newest (max-id) row alone and that row's ``msgContent`` is the
        only edit body source, and the resolved row must carry the fields
        decode needs — a ``msgContent`` body whose ``type`` is a string
        and a parseable ``itemVersionTs`` — or the lookup refuses it:
        resolving a row the codec would reject would
        seal its revision without an event and suppress a later complete
        lookup. A well-formed non-text version is not malformed: it
        resolves and the caller consumes it without an event. A
        terminal-absent outcome returns None — the store reports
        the item missing or its deleted/moderated row holds no version rows
        — and the caller drops the edit with evidence. Every unverified
        outcome (failed read, identity mismatch, malformed rows) raises and
        leaves the edited row retryable — never a stamp fallback, never a
        silent drop.
        """
        kind, number = self.config.destination(channel)
        session = self.session
        if session is None:
            raise SessionError("SimpleX session is unavailable")
        try:
            result = await session.call(
                "item_versions",
                chat_type=kind,
                chat_id=number,
                item_id=item_id,
                contained_deadline=True,
            )
        except SessionError as exc:
            # A session deadline or an unreadable result line on this lookup
            # is recoverable in both ingress paths: no verified answer was
            # produced, so the edit stays retryable — deferred at startup,
            # degraded in live ingress — instead of aborting startup or
            # stopping the native owner. This read-only idempotent call
            # carries the session's contained deadline, so the same session
            # survives to serve the retry. Restart discovery recovers it.
            raise NativeItemVersionUnavailable(
                "SimpleX item version lookup failed inside the session"
            ) from exc
        if not isinstance(result, Mapping):
            raise NativeItemVersionUnavailable(
                "SimpleX item version lookup reply was malformed"
            )
        outcome = result.get("outcome")
        if outcome == "absent":
            return None
        if outcome != "verified":
            raise NativeItemVersionUnavailable(
                "SimpleX item version lookup did not verify the item"
            )
        row = result.get("version")
        version_id = row.get("chatItemVersionId") if isinstance(row, Mapping) else None
        if type(version_id) is not int or not 1 <= version_id <= 2**63 - 1:
            raise NativeItemVersionUnavailable(
                "SimpleX item version rows lack usable version ids"
            )
        content = row.get("msgContent")
        if (
            not isinstance(content, Mapping)
            or not isinstance(content.get("type"), str)
            or _event_timestamp(row.get("itemVersionTs")) is None
            or (
                content.get("type") == "text"
                and not isinstance(content.get("text"), str)
            )
        ):
            # A version body without a string type discriminator, or a
            # text-typed version without a string text field, is a row
            # shape the codec would reject: resolving and sealing it would
            # suppress the later complete lookup of the same version. A
            # well-formed non-text version stays usable and consumes the
            # edit without an event.
            raise NativeItemVersionUnavailable(
                "SimpleX item version rows lack usable version bodies"
            )
        return version_id, row

    def _late_reply_grace_seconds(self) -> float:
        """Seconds a never-retiring late read may pin the drain degraded.

        A contained read times out after ``command_timeout_seconds`` and
        its worker may stay blocked for up to a transfer timeout beyond
        that; several command timeouts plus one transfer timeout bounds
        the wait a legitimately retiring read needs. Past it the read is
        stuck, and only restart discovery recovers the drain.
        """
        seam = self.ctx.attachments if self.ctx is not None else None
        transfer = (
            float(seam.policy.transfer_timeout_seconds) if seam is not None else 0.0
        )
        return (
            _LATE_REPLY_GRACE_TIMEOUTS * self.config.command_timeout_seconds + transfer
        )

    async def _run(self) -> None:
        epoch = self._health_epoch
        session = self.session
        if session is None:
            raise SessionError("SimpleX session is unavailable")
        pending: list[tuple[Any, _EditResolution]] = []
        admission_blocked = False
        while True:
            session.wake.clear()
            if not session.late_awaits:
                # No late read is outstanding: the next refused poll
                # starts a fresh late-read grace.
                self._late_wait_since = None
            if self._spill_reclaims:
                # A timed-out contained read can still write its spill
                # after this caller's own unlink: re-reclaim every cycle
                # until the session's late awaits retire. The worker
                # writes its spill before replying, so an unretired late
                # read is a spill this pass could race — a pass that runs
                # while one remains keeps every tracked path, since the
                # unlink of an absent file proves nothing about a write
                # that may still land. The final pass runs only once no
                # late read remains, and tracking narrows to its failures
                # only behind that pass: an unremovable path stays
                # tracked for the next pass.
                if session.late_awaits or self._active_spill_reads:
                    await asyncio.to_thread(self._unlink_spills)
                else:
                    await self._narrow_spill_reclaims(session)
            try:
                # The native queue drains every cycle, deferrals included:
                # a head edit held for an unverified lookup must not stop
                # the worker's bounded event buffer from emptying. A
                # generic admission failure instead holds backpressure
                # until the blocked head retries, so repeated failures
                # cannot grow pending without bound.
                if not pending or not admission_blocked:
                    admission_blocked = False
                    records = await session.call("events")
                    if not isinstance(records, list):
                        raise AdapterPermanentError("Malformed SimpleX event batch")
                    # A successful poll only issues once no late await
                    # remains, and the worker writes its spill before
                    # replying: every spill a retired contained read
                    # could write has landed by now, so the final unlink
                    # pass runs here and the tracking set it feeds narrows
                    # to the paths that failed removal.
                    await self._narrow_spill_reclaims(session)
                    # Every record carries its own resolution holder, so a
                    # retried record reuses its resolved edit while later
                    # edits resolve as separate revisions.
                    pending.extend((record, _EditResolution()) for record in records)
                    if len(pending) > _PENDING_ADMISSION_LIMIT:
                        # A deferral drains one head retry per cycle, so a
                        # sustained unverified stream can outpace the drop
                        # bound and grow the combined buffer without
                        # limit — the native queue's own guard cannot see
                        # memory this side of the drain. The bound
                        # restarts the owner through the permanent-failure
                        # path, and restart discovery recovers the
                        # unsealed rows.
                        raise AdapterPermanentError(
                            "SimpleX pending admission buffer exceeded its bound"
                        )
                deferred: set[int] = set()
                while pending:
                    record, edit = pending[0]
                    if (
                        not isinstance(record, Mapping)
                        or not isinstance(record.get("chatInfo"), Mapping)
                        or not isinstance(record.get("chatItem"), Mapping)
                    ):
                        raise AdapterPermanentError("Malformed SimpleX event record")
                    item_id = _record_item_id(record)
                    if item_id is not None and item_id in deferred:
                        # This cycle retried the deferred edit at the head;
                        # the poll wait yields and the next cycle re-enters
                        # it before later records.
                        break
                    try:
                        await self._ingest(
                            record["chatInfo"], record["chatItem"], "live", edit=edit
                        )
                    except NativeItemVersionUnavailable:
                        # The unverified record stays retryable without
                        # pinning the queue on it: unrelated records pass
                        # the deferred edit, its item's records stay behind
                        # it, and the deferral itself is bounded.
                        self.admission_failures += 1
                        self._set_state("degraded", epoch=epoch)
                        admission_blocked = False
                        self._defer_unverified_head(pending)
                        if item_id is not None:
                            deferred.add(item_id)
                        continue
                    except NativeAttachmentDeferred:
                        # A transient on the file-transfer path keeps its
                        # record retryable through the same bounded
                        # deferral; the exhaustion decision belongs to the
                        # ingest path, which owns the admission shape.
                        self.inbound_attachment_deferred += 1
                        self._set_state("degraded", epoch=epoch)
                        admission_blocked = False
                        self._defer_unverified_head(pending)
                        if item_id is not None:
                            deferred.add(item_id)
                        continue
                    pending.pop(0)
                    admission_blocked = False
                if not pending:
                    self._set_state("healthy", epoch=epoch)
                if (
                    not pending
                    and not session.late_awaits
                    and time.monotonic() >= self._next_staged_sweep
                ):
                    # Idle cycle: one bounded pass over the staged sends,
                    # so completed media transfers reclaim their sources
                    # during operation instead of holding every outgoing
                    # attachment's bytes until the next restart. Contained
                    # calls only: a late await refuses non-contained work
                    # and the sweep must not queue behind the native read.
                    self._next_staged_sweep = time.monotonic() + _STAGED_SWEEP_SECONDS
                    await self._sweep_staged_sends(session)
            except SessionUnavailable:
                if (
                    not session.failed
                    and session.process is not None
                    and session.process.returncode is None
                    and session.late_awaits
                ):
                    # The poll was refused before any command bytes: a
                    # contained read's late reply still owns the worker's
                    # serial loop. One slow attachment read must not stop
                    # the owner — stay degraded and let the poll interval
                    # bring the next cycle, by which time the reply may
                    # have retired the read and unblocked the queue. A
                    # read that never retires is a stuck worker no poll
                    # interval can unblock: past the grace, stop the
                    # owner so restart discovery recovers the drain.
                    now = time.monotonic()
                    if self._late_wait_since is None:
                        self._late_wait_since = now
                    within_grace = (
                        now - self._late_wait_since < self._late_reply_grace_seconds()
                    )
                else:
                    within_grace = False
                if within_grace:
                    self._set_state("degraded", epoch=epoch)
                else:
                    self._set_state("failed", epoch=epoch)
                    await session.stop()
                    return
            except (SessionError, AdapterPermanentError):
                self._set_state("failed", epoch=epoch)
                await session.stop()
                return
            except asyncio.CancelledError:
                if self._health_active:
                    self._set_state("failed", epoch=epoch)
                raise
            except Exception:
                admission_blocked = True
                self.admission_failures += 1
                self._set_state("degraded", epoch=epoch)
            try:
                await asyncio.wait_for(
                    session.wake.wait(), self.config.poll_interval_seconds
                )
            except TimeoutError:
                pass

    def _defer_unverified_head(
        self, pending: list[tuple[Any, _EditResolution]]
    ) -> None:
        """Re-enqueue an unverified head edit behind the batch, its item with it.

        The record keeps its resolution holder and moves to the queue's
        tail together with every later record of the same item, so
        unrelated records pass the deferred edit while an item's own
        mutations keep their native order behind it. Past the deferral
        limit the record drops with evidence instead of retrying
        forever: the revision stays unsealed, so restart discovery
        re-enters the row once the lookup can verify.
        """
        record, edit = pending.pop(0)
        item_id = _record_item_id(record)
        edit.deferrals += 1
        if edit.deferrals > _UNVERIFIED_EDIT_DEFERRAL_LIMIT:
            self.unverified_edit_drops += 1
            self.ctx.logger.warning(
                "simplexchat dropped the edit of item %s in %s: the version"
                " lookup stayed unverified past %d deferrals",
                item_id,
                chat_channel(record["chatInfo"]),
                _UNVERIFIED_EDIT_DEFERRAL_LIMIT,
            )
            return
        group = [(record, edit)]
        if item_id is not None:
            rest: list[tuple[Any, _EditResolution]] = []
            for entry in pending:
                (group if _record_item_id(entry[0]) == item_id else rest).append(entry)
            pending[:] = rest
        pending.extend(group)

    async def deliver(self, result: RenderingResult) -> AdapterHandoffResult:
        kind, number, text, reply_ref, fallback_text = validate_payload(
            result, self.config
        )
        # validate_payload admits only configured conversation channels, so
        # the target is a concrete channel string from this point on.
        channel = result.target_channel
        if channel is None:
            raise AdapterPermanentError("Unconfigured SimpleX conversation")
        codec = self.codec
        if (
            self.state not in {"healthy", "degraded"}
            or self.session is None
            or self.ledger is None
            or codec is None
        ):
            raise AdapterSendError("SimpleX adapter is not available")
        provenance = result.attempt_provenance
        if (
            provenance is None
            or provenance.target_adapter != self.adapter_id
            or provenance.target_channel != result.target_channel
            or provenance.event_id != result.event_id
        ):
            raise AdapterPermanentError(
                "SimpleX requires matching delivery attempt provenance"
            )
        # Media sends gate the attachment policy before anything reserves:
        # a disabled policy stops outbound transfers of stored files too,
        # and the refusal must not strand a reservation.
        media = "attachment" in result.payload
        content_ref: str | None = None
        attachment_filename: str | None = None
        if media:
            descriptor = attachment_descriptor_from_event_payload(result.payload)
            if descriptor is None or not descriptor.retained:
                reason = (
                    descriptor.unavailable_reason
                    if descriptor is not None
                    else "not_retained"
                )
                raise AdapterPermanentError(f"attachment_unavailable:{reason}")
            content_ref = descriptor.content_ref
            attachment_filename = descriptor.filename
            seam = self.ctx.attachments if self.ctx is not None else None
            if seam is None or not seam.policy.enabled:
                raise AdapterPermanentError("attachment_unavailable:policy_disabled")
        # Resolve quote scope before reserving. If the profile/user/chat no
        # longer matches, freeze the readable fallback as the outgoing body.
        quoted_item_id = codec.quote_item_id(channel, reply_ref) if reply_ref else None
        if reply_ref and quoted_item_id is None:
            assert fallback_text is not None
            text, reply_ref, fallback_text = fallback_text, None, None
        # Set only once the native send trigger is issued: a task cancelled
        # before that point has put no native command bytes on the wire, so
        # its unsent reservation releases for a replayable retry instead of
        # sealing an unknown-acceptance verdict over a send that never left.
        submitted = False
        quote_lookup_pending = False
        try:
            reserved, native_id = self.ledger.reserve(
                provenance,
                channel,
                text,
                reply_ref=reply_ref,
                fallback_text=fallback_text,
                content_ref=content_ref,
            )
            if not reserved and native_id is None:
                raise ValueError(
                    "SimpleX handoff outcome is uncertain; inspect the native profile before retrying"
                )
            if reserved:
                # Seal both permitted outcomes before consulting native state.
                # Accepted reservations bypass this check and never send again.
                if quoted_item_id is not None:
                    quote_lookup_pending = True
                    available = await self.session.call(
                        "quote_target",
                        chat_type=kind,
                        chat_id=number,
                        item_id=quoted_item_id,
                    )
                    quote_lookup_pending = False
                    if type(available) is not bool:
                        raise ValueError("Invalid native quote lookup result")
                    if not available:
                        assert fallback_text is not None
                        text, quoted_item_id = fallback_text, None
                staging: Path | None = None
                if media:
                    assert content_ref is not None and self.ctx is not None
                    seam = self.ctx.attachments
                    assert seam is not None
                    # The permit bounds the retained-bytes load: the seam
                    # contract scopes transfer permits to the binary
                    # transfer itself — acquire before allocating or
                    # reading a full blob — and core bounds concurrent
                    # deliveries separately, so staging and the native
                    # send trigger run outside it. Each stage carries the
                    # policy deadline. Preparation failures release the
                    # unsent reservation below: nothing reached the native
                    # queue, so the attempt stays retryable and its reason
                    # stays specific.
                    try:
                        stored = await self._load_attachment(
                            seam, result.event_id, content_ref
                        )
                        staging = await self._stage_attachment(
                            stored.data, attachment_filename
                        )
                    except AttachmentContentUnavailableError as exc:
                        self.ledger.release(provenance)
                        raise AdapterPermanentError(
                            f"attachment_unavailable:{exc.reason}"
                        ) from None
                    except AttachmentTransferPermitTimeoutError as exc:
                        self.ledger.release(provenance)
                        raise AdapterSendError(
                            f"attachment transfer permit: {exc}", transient=True
                        ) from None
                    except TimeoutError:
                        self.ledger.release(provenance)
                        raise AdapterSendError(
                            "attachment transfer timed out", transient=True
                        ) from None
                    except AdapterPermanentError:
                        # The pre-stage oversize belt keeps its specific
                        # classification: nothing was sent, so the
                        # reservation releases instead of stranding the
                        # outbox behind a generic uncertain handoff.
                        self.ledger.release(provenance)
                        raise
                    except OSError as exc:
                        # A failed staging write (full disk, lost scratch
                        # directory) sent nothing: release for the retry
                        # instead of the generic uncertain handoff.
                        self.ledger.release(provenance)
                        raise AdapterSendError(
                            f"attachment staging failed: {exc}", transient=True
                        ) from None
                    # Durable before any native command bytes: an uncertain
                    # submission leaves the row in the ledger. The pinned
                    # sender stores the staged path in its agent store and a
                    # background worker reads and encrypts the source after
                    # this RPC returns (simplexmq ``xftpPrepareSendFile`` /
                    # ``prepareFile``), so the file outlives the handoff and
                    # the start sweep reclaims it only once a native read
                    # proves the sender moved past the source.
                    try:
                        self.ledger.stage(provenance, str(staging))
                    except Exception as exc:
                        # Binding the staged path failed before any native
                        # command bytes: release the reservation and reclaim
                        # the unowned source so a retry starts clean.
                        try:
                            self.ledger.release(provenance)
                        finally:
                            await self._discard_staged_source(str(staging))
                        raise AdapterSendError(
                            f"attachment staging failed: {exc}", transient=True
                        ) from None
                    submitted = True
                    records = await self.session.call(
                        "send",
                        chat_type=kind,
                        chat_id=number,
                        text=text,
                        quoted_item_id=quoted_item_id,
                        file_path=str(staging),
                    )
                else:
                    submitted = True
                    records = await self.session.call(
                        "send",
                        chat_type=kind,
                        chat_id=number,
                        text=text,
                        quoted_item_id=quoted_item_id,
                    )
                if (
                    not isinstance(records, list)
                    or len(records) != 1
                    or chat_channel(records[0].get("chatInfo", {}))
                    != result.target_channel
                ):
                    raise ValueError(
                        "SimpleX returned an unexpected native send result"
                    )
                item = records[0].get("chatItem", {})
                item_id = item.get("meta", {}).get("itemId")
                msg_content = item.get("content", {}).get("msgContent", {})
                direction_ok = item.get("chatDir", {}).get("type") == (
                    "groupSnd" if kind == "group" else "directSnd"
                )
                if media:
                    native_file = item.get("file")
                    body_ok = (
                        msg_content.get("type") == "file"
                        and msg_content.get("text") == text
                        and isinstance(native_file, Mapping)
                        and type(native_file.get("fileId")) is int
                        and native_file["fileId"] > 0
                    )
                else:
                    body_ok = (
                        msg_content.get("type") == "text"
                        and msg_content.get("text") == text
                    )
                if (
                    type(item_id) is not int
                    or item_id <= 0
                    or not direction_ok
                    or item.get("content", {}).get("type") != "sndMsgContent"
                    or not body_ok
                ):
                    raise ValueError("SimpleX native send identity or body differs")
                native_id = codec.reference(channel, item_id)
                if media:
                    self.outbound_attachment_transfers += 1
                self.ledger.accepted(provenance, native_id)
        except asyncio.CancelledError as exc:
            if quote_lookup_pending:
                # The quote lookup is part of the sealed native-quote handoff:
                # a cancellation during lookup retains the reservation rather
                # than rewriting the attempt as unsent.
                raise
            if submitted and not isinstance(exc, PreWriteCancellation):
                # Cancellation after the trigger may have reached the native
                # queue: keep the reservation so the retry resolves through
                # the ledger's uncertain path.
                raise
            # Cancellation before any native command bytes were written —
            # the quote lookup, the seam load, the staging write, or a send
            # still queued on the session lock, which the session marks as
            # a pre-write cancellation. Release the unsent reservation and
            # reclaim the staged file exactly as the pre-wire
            # SessionUnavailable arm does, so the retry replays instead of
            # resolving permanently uncertain.
            await self._discard_staged_source(self.ledger.release(provenance))
            raise
        except SessionUnavailable:
            # call() refused before writing to the worker — the quote lookup
            # or the send trigger itself. A retry is safe: release the
            # unsent reservation and reclaim the staged file, which no
            # native command bytes ever named.
            await self._discard_staged_source(self.ledger.release(provenance))
            raise AdapterSendError(
                "SimpleX session was unavailable before send", transient=True
            ) from None
        except (AdapterPermanentError, AdapterSendError):
            # Typed adapter failures keep their classification: the
            # preparation handlers above already released the reservation
            # they accompany, and a generic rewrap here would erase both
            # the reason and the retryability.
            raise
        except Exception:
            # Rejections returned by the SDK are NOT proven unsent: the native
            # API may have enqueued before reporting an error. Fail closed.
            raise AdapterPermanentError(
                "SimpleX handoff is uncertain or invalid; inspect the native profile before retrying"
            ) from None
        return AdapterHandoffResult(
            native_message_id=native_id,
            native_channel_id=result.target_channel,
            confirmation_level="local_queue",
            note=(
                "Persisted in the native SimpleX queue; remote receipt is not inferred"
                if reserved
                else "Reused an earlier persisted native handoff; no new text was submitted"
            ),
        )

    async def _load_attachment(self, seam: Any, event_id: str, content_ref: str) -> Any:
        """Load one event's retained bytes under a permit and the deadline.

        The deadline and a shutdown cancellation cancel the waiter, not
        the load: the held permit joins a reaper that releases it once the
        actual load stops, so the concurrency cap keeps counting the
        stalled transfer.
        """
        timeout = float(seam.policy.transfer_timeout_seconds)
        permit_cm = seam.permits.acquire()
        held = False
        try:
            await permit_cm.__aenter__()
            held = True
            load_task = asyncio.ensure_future(
                seam.content.load_for_event(event_id, content_ref)
            )
            try:
                stored = await asyncio.wait_for(
                    asyncio.shield(load_task), timeout=timeout
                )
            except TimeoutError:
                held = False
                self._reap_after_read(load_task, permit_cm)
                raise
            except asyncio.CancelledError:
                held = False
                self._reap_after_read(load_task, permit_cm)
                raise
        finally:
            if held:
                await permit_cm.__aexit__(None, None, None)
        max_bytes = seam.policy.max_attachment_bytes
        if stored.size_bytes > max_bytes:
            # Core never retains oversize, so this is a belt: refuse before
            # any bytes stage rather than send past the operator budget.
            raise AdapterPermanentError("attachment_unavailable:oversized")
        return stored

    async def _stage_attachment(self, data: bytes, filename: str | None) -> Path:
        """Write retained bytes to one private staging file for the native send.

        Each send stages under its own private directory, so the pinned
        sender's ``takeFileName`` derivation advertises the descriptor's
        filename to the recipient instead of an opaque UUID. The file
        outlives the handoff until the start sweep proves native
        ownership passed; a failed write removes its own partial file.
        The staged bytes and the entries that name them are synchronized
        before the path is recorded: native acceptance is durable the
        moment the send returns and the accepted handoff never
        resubmits, so unsynchronized staging would let a crash restart
        the transfer against a missing or truncated source.
        """
        root = Path(self.config.state_dir) / "attachments" / "snd" / uuid4().hex
        staging = root / _staged_filename(filename)
        inflight: list[asyncio.Task[Any]] = []
        try:
            mkdir = asyncio.create_task(
                asyncio.to_thread(root.mkdir, 0o700, True, True)
            )
            inflight.append(mkdir)
            await asyncio.shield(mkdir)
            write = asyncio.create_task(
                asyncio.to_thread(_write_durable, staging, data)
            )
            inflight.append(write)
            await asyncio.shield(write)
        except BaseException:
            # Cancellation does not stop a running ``to_thread`` operation:
            # a removed root can still be recreated by the thread behind
            # it. Shield each started filesystem operation from cancellation
            # and drain it before cleanup, so no directory or partial file
            # can land after the removal.
            if inflight:
                drain = asyncio.gather(*inflight, return_exceptions=True)
                while not drain.done():
                    try:
                        await asyncio.shield(drain)
                    except asyncio.CancelledError:
                        continue
                drain.result()
            await asyncio.to_thread(shutil.rmtree, root, True)
            raise
        return staging

    @staticmethod
    async def _discard_staged_source(staged: str | None) -> None:
        """Reclaim one staged send's private directory, if any was bound."""
        if staged is not None:
            await asyncio.to_thread(shutil.rmtree, Path(staged).parent, True)

    async def _sweep_staged_sends(self, session: SimplexChatSession) -> None:
        """Release staged outbound sources native processing no longer needs.

        The pinned sender stores the staged path in its agent store and its
        background ``xftp_snd`` worker reads and encrypts the source after
        the send command returned (simplexmq ``xftpPrepareSendFile`` and
        ``prepareFile``), so deletion must wait for a verified native
        ownership boundary: the sent item's file status moving past
        ``sndStored`` — encryption finished, upload running from the
        encrypted copy — or the item disappearing, which cancels its
        transfer. Rows with a native identity verify that exact item
        through the typed item-versions lookup: absence from a paginated
        page is not proof a still-stored item is gone — pagination can
        miss it (a backdated neighbor reorders the page below the anchor)
        — while the exact lookup's ``absent`` outcome is the store's
        authoritative verdict and its ``unverified`` outcome keeps the
        file. Rows whose send never resolved natively match their source
        path against the channel's newest page instead, and unmatched
        files stay durable because the uncertain handoff may still have
        reached the native queue. Each pass walks at most
        ``_STAGED_SWEEP_MAX_ROWS`` rows within ``_STAGED_SWEEP_MAX_SECONDS``
        from a rotating cursor, so a backlog beyond one pass's bound waits
        for later cycles instead of starving the drain's event poll.
        Best-effort per row: one failure keeps its file for the next sweep.
        """
        assert self.ledger is not None
        rows = self.ledger.staged_handoffs()
        if not rows:
            return
        deadline = time.monotonic() + _STAGED_SWEEP_MAX_SECONDS
        start = self._sweep_cursor % len(rows)
        visited = 0
        for offset in range(min(len(rows), _STAGED_SWEEP_MAX_ROWS)):
            if visited and time.monotonic() >= deadline:
                break
            outbox, attempt, request, native_id, staged = rows[
                (start + offset) % len(rows)
            ]
            visited += 1
            try:
                channel = json.loads(request)[1]
                kind, number = self.config.destination(channel)
                item_id = (
                    None if native_id is None else int(native_id.rsplit(":", 1)[1])
                )
                if item_id is not None:
                    reply = await session.call(
                        "item_versions",
                        chat_type=kind,
                        chat_id=number,
                        item_id=item_id,
                        contained_deadline=True,
                    )
                    released = self._staged_item_released(reply)
                else:
                    page = await session.call(
                        "file_status",
                        chat_type=kind,
                        chat_id=number,
                        before=None,
                        contained_deadline=True,
                    )
                    released = self._staged_path_released(page, staged)
                if released:
                    await asyncio.to_thread(shutil.rmtree, Path(staged).parent, True)
                    if not Path(staged).parent.exists():
                        self.ledger.clear_stage(outbox, attempt)
                        self.outbound_staged_swept += 1
                    elif self.ctx is not None:
                        # An incomplete removal leaves a live source behind
                        # while the row still names it: clearing the row
                        # would orphan the directory, since no later sweep
                        # looks at a row the ledger dropped.
                        self.ctx.logger.warning(
                            "simplexchat kept the staged source of %s attempt %s: "
                            "its removal did not finish",
                            outbox,
                            attempt,
                        )
            except SessionUnavailable:
                break
            except (SessionError, ValueError, OSError) as exc:
                if self.ctx is not None:
                    self.ctx.logger.warning(
                        "simplexchat kept the staged source of %s attempt %s: %s",
                        outbox,
                        attempt,
                        exc,
                    )
        self._sweep_cursor = (start + visited) % len(rows)

    @staticmethod
    def _staged_item_released(reply: Any) -> bool:
        """Whether one exact-item read proves the staged source released.

        ``absent`` is the store's authoritative verdict that the item is
        gone: its transfer was cancelled, so nothing reads the source.
        ``verified`` names the item itself, and its CIFile status decides
        — ``sndStored`` keeps the source (the sender may still be reading
        it), any later status or a file-less row releases it.
        ``unverified`` — a failed read, an identity mismatch, a malformed
        reply — is inconclusive and keeps the source for the next sweep.
        """
        if not isinstance(reply, Mapping):
            return False
        outcome = reply.get("outcome")
        if outcome == "absent":
            return True
        if outcome != "verified":
            return False
        status = _file_status(reply.get("file"))
        return status is None or status != "sndStored"

    @staticmethod
    def _staged_path_released(page: Any, staged: str) -> bool:
        """Whether one newest-page read releases an uncertain row's source.

        Only a row that names the staged path decides: a status past
        ``sndStored`` proves the sender moved to the encrypted copy, and a
        file-less match carries no transfer at all. An unmatched page is
        inconclusive — the uncertain handoff may still be queued
        natively — so the file stays durable for the next sweep.
        """
        rows = page.get("chatItems") if isinstance(page, Mapping) else None
        if not isinstance(rows, list):
            return False
        for row in rows:
            if not isinstance(row, Mapping):
                continue
            native_file = row.get("file")
            source = (
                native_file.get("fileSource")
                if isinstance(native_file, Mapping)
                else None
            )
            if isinstance(source, Mapping) and source.get("filePath") == staged:
                status = _file_status(native_file)
                return status is None or status != "sndStored"
        return False

    async def stop(self, timeout: float = 5.0) -> None:
        self._health_active = False
        self._health_epoch += 1
        self._reported_health = None
        # Even cancellation of task gathering must not readmit native sends.
        self._set_state("failed")
        if self.task is not None:
            self.task.cancel()
            await asyncio.gather(self.task, return_exceptions=True)
            self.task = None
        if self.session is not None:
            try:
                await self.session.stop()
            except BaseException:
                self._set_state("failed")
                raise
            self.session = None
            # The worker is reaped: every late contained read has landed
            # and its spill write is on disk, so one final pass removes
            # the spills the drain never got to.
            self._spill_reclaims = await asyncio.to_thread(self._unlink_spills)
        if self.inbox is not None:
            self.inbox.close()
            self.inbox = None
        if self.ledger is not None:
            self.ledger.close()
            self.ledger = None
        self._set_state("unknown")

    def _native_task_done(self, task: asyncio.Task[None], epoch: int) -> None:
        """Observe unexpected native-owner exit, including cancellation before first execution."""
        if not self._health_active or epoch != self._health_epoch:
            return
        if task.cancelled() or task.exception() is not None:
            self._set_state("failed", epoch=epoch)

    def _set_state(self, state: str, *, epoch: int | None = None) -> None:
        """Publish existing native-owner observations without adding polling or send authority."""
        if epoch is not None and epoch != self._health_epoch:
            return
        self.state = state
        if (
            not self._health_active
            or self.ctx is None
            or state not in {"healthy", "degraded", "failed"}
        ):
            return
        report = getattr(self.ctx, "report_health", None)
        if report is None or self._reported_health == state:
            return
        try:
            report(self._health_info())
            self._reported_health = state
        except Exception as exc:
            self.ctx.logger.warning(
                "simplexchat health notification failed (%s)", type(exc).__name__
            )

    async def health_check(self) -> AdapterInfo:
        """Read the native owner's retained local health without another native call."""
        return self._health_info()

    def _health_info(self) -> AdapterInfo:
        """Use the same native-owner state for explicit probes and reports."""
        return AdapterInfo(
            self.adapter_id,
            self.platform,
            self.role,
            "0.4.0",
            self._capabilities,
            health=self.state,
        )

    def startup_info(self) -> dict[str, object]:
        """Report the installed client SDK version for the startup block."""
        return build_startup_info()

    def diagnostics(self) -> dict[str, object]:
        """Expose retained health and explicit unknowns without native I/O."""
        return {
            **dict.fromkeys(sorted(COMMON_DIAGNOSTIC_KEYS)),
            "health": self.state,
            "mode": "live",
            "adapter_id": self.adapter_id,
            "health_scope": "native_profile",
            "peer_reachability": "not_inferred",
            "configured_conversations": len(self.config.chats),
            "admission_failures": self.admission_failures,
            "absent_edit_drops": self.absent_edit_drops,
            "unverified_edit_drops": self.unverified_edit_drops,
            "recovery_deletion_skips": self.recovery_deletion_skips,
            "pending_edit_drops": self.pending_edit_drops,
            "inbound_attachment_retained": self.inbound_attachment_retained,
            "inbound_attachment_unavailable": self.inbound_attachment_unavailable,
            "inbound_attachment_deferred": self.inbound_attachment_deferred,
            "outbound_attachment_transfers": self.outbound_attachment_transfers,
            "outbound_staged_swept": self.outbound_staged_swept,
        }

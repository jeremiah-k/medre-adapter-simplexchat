import asyncio
import logging
import os
from copy import deepcopy
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from medre.core.contracts.adapter import AdapterContext
from medre.core.events.delivery import DeliveryAttemptProvenance
from medre.core.ingress.content import (
    AttachmentContentUnavailableError,
    StoredAttachmentContent,
)
from medre.core.rendering.renderer import RenderingResult

from medre.adapters.simplexchat.config import SimplexChatConfig
from medre.adapters.simplexchat.session import SessionError, SessionUnavailable

NOW = datetime(2026, 10, 18, tzinfo=timezone.utc)


def info():
    return {
        "type": "group",
        "groupInfo": {
            "groupId": 1,
            "membership": {"memberStatus": "connected", "memberId": "local-member"},
        },
    }


def item(number=20, **updates):
    return {
        "meta": {
            "itemId": number,
            "itemTs": NOW.isoformat(),
            "itemEdited": False,
            "createdAt": NOW.isoformat(),
        },
        "chatDir": {
            "type": "groupRcv",
            "groupMember": {
                "groupMemberId": 2,
                "localDisplayName": "Alice",
                "blockedByAdmin": False,
            },
        },
        "content": {
            "type": "rcvMsgContent",
            "msgContent": {"type": "text", "text": "Hello <SimpleX> & 世界"},
        },
        **updates,
    }


# Native CIMeta stamps every edit with an ISO-8601 `updatedAt` field
# (verified in the pinned SDK wheel's generated types).
UPDATED_AT = "2026-10-18T01:02:03Z"


def edited_item(number=20, text="Edited body", updated_at=UPDATED_AT, **updates):
    row = item(number)
    row["meta"].update({"itemEdited": True, "updatedAt": updated_at})
    row["content"] = {
        "type": "rcvMsgContent",
        "msgContent": {"type": "text", "text": text},
    }
    row.update(updates)
    return row


def deleted_item(number=20, deleted_type="deleted", deleted_by=None, **updates):
    # Post-state row (ChatItemDeletion.toChatItem) as the pinned 7.1.3 SDK
    # emits it: CIMeta gains itemDeleted and updatedAt, while the original
    # received content is kept unless full-delete moderation rewrote it.
    # A moderated marker names the moderating member (CIDeleted_moderated).
    marker: dict[str, object] = {"type": deleted_type, "deletedTs": UPDATED_AT}
    if deleted_by is not None:
        marker["byGroupMember"] = {"memberId": deleted_by}
    row = item(number)
    row["meta"].update({"updatedAt": UPDATED_AT, "itemDeleted": marker})
    row.update(updates)
    return row


# A CIFile as the pinned 7.1.3 SDK emits it: identity, declared size and
# status ride the item's `file` field; a completed transfer carries the
# at-rest `fileSource` the worker reads through.
def native_file(
    file_id=7,
    name="report.pdf",
    size=64,
    status="rcvInvitation",
    source=None,
    **updates,
):
    file: dict[str, object] = {
        "fileId": file_id,
        "fileName": name,
        "fileSize": size,
        "fileStatus": {"type": status},
        "fileProtocol": "XFTP",
    }
    if source is not None:
        file["fileSource"] = source
    file.update(updates)
    return file


def file_item(number=20, *, text="", content_type="file", **file_updates):
    """One received chat item carrying a file, invitation-shaped by default."""
    return item(
        number,
        file=native_file(**file_updates),
        content={
            "type": "rcvMsgContent",
            "msgContent": {"type": content_type, "text": text},
        },
    )


def completed_file(number=20, *, path, text="", crypto=None, **updates):
    """One completed received file: rcvComplete with the at-rest source."""
    source: dict[str, object] = {"filePath": str(path)}
    if crypto is not None:
        source["cryptoArgs"] = crypto
    return file_item(
        number,
        text=text,
        status="rcvComplete",
        source=source,
        **updates,
    )


def file_complete_event(number=20, user=1, **updates):
    """The pinned rcvFileComplete event: user plus the finished AChatItem."""
    return {
        "type": "rcvFileComplete",
        "user": {"userId": user},
        "chatItem": {"chatInfo": info(), "chatItem": completed_file(number, **updates)},
    }


def version(number=41, text="Edited body", **updates):
    """One native chat_item_versions row as the pinned 7.1.3 SDK emits it."""
    return {
        "chatItemVersionId": number,
        "msgContent": {"type": "text", "text": text},
        "itemVersionTs": UPDATED_AT,
        "createdAt": UPDATED_AT,
        **updates,
    }


def baseline_version(row):
    # The native client derives the item's baseline version from the row
    # itself: the version stamp is the item's own itemTs and createdAt is
    # CIMeta's, mirroring the pinned client's mkItemVersion — never the
    # volatile updatedAt that reads and edits bump.
    return {
        "chatItemVersionId": row["meta"]["itemId"],
        "msgContent": row["content"].get("msgContent"),
        "itemVersionTs": row["meta"]["itemTs"],
        "createdAt": row["meta"]["createdAt"],
    }


@pytest.fixture
def config(tmp_path):
    prefix = tmp_path / "profile"
    prefix.with_name("profile_chat.db").touch()
    return SimplexChatConfig(
        "sx",
        database_prefix=str(prefix),
        state_dir=str(tmp_path / "state"),
        chats=("group:1",),
        relay_prefix="",
        poll_interval_seconds=0.01,
    )


@pytest.fixture
def context():
    checkpoints = {}

    async def commit(stream, cursor, metadata):
        checkpoints[stream] = SimpleNamespace(cursor=cursor, metadata_json=metadata)

    ctx = AdapterContext(
        "sx",
        AsyncMock(),
        logging.getLogger("simplex-test"),
        lambda: NOW,
        asyncio.Event(),
        admit_inbound=AsyncMock(),
        load_checkpoint=AsyncMock(side_effect=lambda key: checkpoints.get(key)),
        commit_checkpoint=AsyncMock(side_effect=commit),
    )
    return ctx, checkpoints


def attempt(number=1):
    return DeliveryAttemptProvenance(
        "event", "plan", "sx", "group:1", "outbox", number, "live"
    )


def rendered(provenance=None, **updates):
    return RenderingResult(
        **{
            "event_id": "event",
            "target_adapter": "sx",
            "target_channel": "group:1",
            "payload": {"text": "Rendered message", "chat_type": "group", "chat_id": 1},
            "attempt_provenance": provenance,
            **updates,
        }
    )


class StoredContent:
    """Association-scoped retained-content access stub for seam tests."""

    def __init__(self):
        self.blobs = {}
        self.refusals = {}

    def retain(self, event_id, content_ref, data):
        self.blobs[(event_id, content_ref)] = data

    def refuse(self, content_ref, reason):
        self.refusals[content_ref] = reason

    async def load_for_event(self, event_id, content_ref):
        reason = self.refusals.get(content_ref)
        if reason is not None:
            raise AttachmentContentUnavailableError(
                f"refused {content_ref}", reason=reason
            )
        data = self.blobs.get((event_id, content_ref))
        if data is None:
            raise AttachmentContentUnavailableError(
                f"missing {content_ref}", reason="content_missing"
            )
        return StoredAttachmentContent(
            content_ref=content_ref, size_bytes=len(data), data=data
        )


def stored_content_stub(*blobs):
    """A seam content stub that retains the given byte payloads in order."""
    content = StoredContent()
    for data in blobs:
        content.blobs[("evt-file", "sha256:" + "ab" * 32)] = data
    return content


def attachment_seam(
    *,
    enabled=True,
    max_attachment_bytes=1024,
    transfer_timeout_seconds=2.0,
    max_concurrent=1,
    content=None,
):
    from medre.core.ingress.content import (
        AttachmentPolicyState,
        AttachmentRuntimeSeam,
        AttachmentTransferPermits,
    )

    policy = AttachmentPolicyState(
        enabled=enabled,
        max_attachment_bytes=max_attachment_bytes,
        transfer_timeout_seconds=transfer_timeout_seconds,
    )
    return AttachmentRuntimeSeam(
        policy=policy,
        permits=AttachmentTransferPermits(
            max_concurrent=max_concurrent,
            acquire_timeout_seconds=min(transfer_timeout_seconds, 1.0),
        ),
        content=content if content is not None else StoredContent(),
    )


def context_with(attachments=None):
    """An AdapterContext whose seam matches the one under test."""

    def build():
        checkpoints = {}

        async def commit(stream, cursor, metadata):
            checkpoints[stream] = SimpleNamespace(cursor=cursor, metadata_json=metadata)

        return (
            AdapterContext(
                "sx",
                AsyncMock(),
                logging.getLogger("simplex-test"),
                lambda: NOW,
                asyncio.Event(),
                admit_inbound=AsyncMock(),
                load_checkpoint=AsyncMock(side_effect=lambda key: checkpoints.get(key)),
                commit_checkpoint=AsyncMock(side_effect=commit),
                attachments=attachments,
            ),
            checkpoints,
        )

    return build


async def wait_until(predicate):
    async with asyncio.timeout(3):
        loop = asyncio.get_running_loop()
        while not predicate():
            future = loop.create_future()
            timer = loop.call_later(0.001, future.set_result, None)
            try:
                await future
            finally:
                timer.cancel()


class NativeSession:
    def __init__(self, config, rows=None, versions=None):
        self.config = config
        self.rows = rows if rows is not None else []
        # chat_item_versions rows never ride item payloads; the fake stores
        # the real wire shape. An item without native version rows exposes
        # its synthesized baseline (the native client derives one version
        # with id == itemId carrying the item's content for it); edits
        # append higher autoincremented ids, so tests set them explicitly.
        self.versions = {
            row["meta"]["itemId"]: [baseline_version(row)] for row in self.rows
        }
        if versions:
            self.versions.update(versions)
        self.lease = SimpleNamespace(namespace="profile-uuid")
        self.wake = asyncio.Event()
        self.events = []
        self.calls = []
        self.started = False
        self.closed = False
        self.sent = []
        self.sent_files = []
        self.fail_send = False
        # Native file-transfer surface: pending incoming files by id, and
        # the bytes each completed at-rest source path holds.
        self.pending_files = {}
        self.files_by_path = {}
        self.fail_receive = False
        # The worker's typed transient: the native acceptance errors and
        # the reply reports {"outcome": "failed"} instead of raising.
        self.failed_receive = False
        # The sender cancelled before the transfer started: the pinned
        # terminal reply the invitation drop handles without retrying.
        self.cancelled_receive = False
        self.fail_read = False
        # A contained read that errors while its worker keeps running:
        # the spill write lands after the caller's own cleanup, which is
        # exactly the abandoned-read lifecycle the drain reclaims. The
        # test releases the worker's spill through an event barrier; the
        # late write retires its own command id before the reply is treated
        # as observed.
        self.fail_read_with_late_spill = False
        self.late_spill_targets: list[str] = []
        self.late_spill_writes: list[str] = []
        self.late_spill_started = asyncio.Event()
        self.late_spill_release = asyncio.Event()
        self.late_spill_written = asyncio.Event()
        self.receive_calls = []
        self.read_calls = []
        # The session surface the drain loop consults around refusals:
        # liveness for the degrade-vs-stop decision, and the late-await
        # marker that refuses non-contained polls.
        self.failed = False
        self.process = SimpleNamespace(returncode=None)
        self.late_awaits: set[str] = set()
        # A contained read that stays pending past its caller: a fake
        # worker task writes the spill behind a release barrier, like the
        # real worker finishing its read after the RPC future died.
        self.stall_read = False
        self.stall_read_started = asyncio.Event()
        self.stall_read_release = asyncio.Event()
        self.stall_spill_written = asyncio.Event()
        self.stall_spill_writes: list[str] = []
        # Set when a non-contained call is refused while a late reply stays
        # possible, like the real session's pre-wire refusal.
        self.late_poll_refused = asyncio.Event()
        # A hard-deleted history row: the store stops returning it, and a
        # `before` pagination anchor naming it fails with the store's
        # chatItemNotFound. The count is the number of successful anchor
        # reads served before the deletion lands between two reads.
        self.anchor_deletions = {}

    async def start(self, **kwargs):
        pass

    async def stop(self):
        self.closed = True

    async def call(self, op, *, contained_deadline=False, **args):
        self.calls.append((op, args))
        if self.late_awaits and not contained_deadline:
            # Mirror the real session: a retired contained command's late
            # reply still owns the worker's serial loop, so non-contained
            # work refuses before writing anything.
            self.late_poll_refused.set()
            raise SessionUnavailable(
                "SimpleX session awaits a contained command's late reply"
            )
        if op == "start":
            self.started = True
            return True
        if op == "history":
            # Recovery must finish before reception starts; the sweep's
            # post-start probes use their own `file_status` operation.
            assert (
                not self.started
            ), "History recovery must finish before reception starts"
            return await self.history_page(args)
        if op == "events":
            result, self.events = self.events, []
            return result
        if op == "file_status":
            # One staged-source probe: same page read, but legitimate after
            # reception started — the owner's sweep runs once per start.
            return await self.history_page(args)
        if op == "quote_target":
            return True
        if op == "item_versions":
            # Explicitly seeded entries keep their precedence (edit tests
            # pin them, including forced-unverified ``None`` entries).
            # Only an item the stub carries no version entry for resolves
            # from the live row, so rows seeded after construction — the
            # staged-send sweep's rows — verify exactly like rows the
            # stub was built with, CIFile included.
            stored = self.versions.get(args["item_id"])
            live = next(
                (row for row in self.rows if row["meta"]["itemId"] == args["item_id"]),
                None,
            )
            if (
                stored is None
                and args["item_id"] not in self.versions
                and live is not None
            ):
                version_row = baseline_version(live)
                if type(version_row.get("chatItemVersionId")) is not int:
                    return {"outcome": "unverified"}
                return {
                    "outcome": "verified",
                    "version": deepcopy(version_row),
                    "file": deepcopy(live.get("file")),
                }
            if stored is None:
                return {"outcome": "unverified"}
            if isinstance(stored, dict):
                return stored
            # The worker's reply carries only the newest version row and
            # refuses rows without usable ids; the fake mirrors that wire
            # contract, malformed ids included.
            newest = None
            for row in stored:
                row_id = row.get("chatItemVersionId") if isinstance(row, dict) else None
                if type(row_id) is not int or not 1 <= row_id <= 2**63 - 1:
                    return {"outcome": "unverified"}
                if newest is None or row_id > newest["chatItemVersionId"]:
                    newest = row
            if newest is None:
                return {"outcome": "unverified"}
            # The worker returns the verified item's CIFile with every
            # lookup, so a seeded file-bearing row must not decay to a
            # file-less reply here: the staged-send sweep would take its
            # file-less release branch instead of keeping the source.
            return {
                "outcome": "verified",
                "version": deepcopy(newest),
                "file": deepcopy(live.get("file")) if live is not None else None,
            }
        if op == "send":
            self.sent.append(args)
            if self.fail_send:
                raise RuntimeError("native outcome unknown")
            media = args.get("file_path") is not None
            if media:
                self.sent_files.append(args)
            msg_content: dict[str, object] = (
                {"type": "file", "text": args["text"]}
                if media
                else {"type": "text", "text": args["text"]}
            )
            native_item = item(
                100,
                chatDir={"type": "groupSnd"},
                content={"type": "sndMsgContent", "msgContent": msg_content},
            )
            if media:
                native_item["file"] = {
                    "fileId": 900,
                    "fileName": "sent.bin",
                    "fileSize": 4,
                    "fileStatus": {"type": "sndStored"},
                    "fileProtocol": "XFTP",
                }
            return [{"chatInfo": info(), "chatItem": native_item}]
        if op == "receive_file":
            self.receive_calls.append(args)
            if self.fail_receive:
                raise SessionError("native acceptance failed")
            if self.failed_receive:
                return {"outcome": "failed"}
            if self.cancelled_receive:
                return {"outcome": "cancelled"}
            destination = args["destination"]
            payload = self.pending_files.get(args["file_id"], b"")
            await asyncio.to_thread(Path(destination).write_bytes, payload)
            self.files_by_path[str(destination)] = payload
            return {"outcome": "accepted"}
        if op == "read_file":
            self.read_calls.append(args)
            if self.fail_read:
                raise SessionError("native read failed")
            if self.stall_read:
                spill = args["spill"]
                command = uuid4().hex
                self.late_awaits.add(command)
                self.stall_read_started.set()

                async def stalled_worker() -> None:
                    await self.stall_read_release.wait()
                    await asyncio.to_thread(Path(spill).write_bytes, b"late-spill")
                    self.stall_spill_writes.append(spill)
                    self.late_awaits.discard(command)
                    self.stall_spill_written.set()

                asyncio.create_task(stalled_worker())
                # The read itself stays pending until the barrier
                # releases: a shielded waiter outlives a deadline or a
                # cancelled caller, so the reply must still land for the
                # reaper that awaits it.
                await self.stall_read_release.wait()
                return {"outcome": "failed"}
            if self.fail_read_with_late_spill:
                # The real session keeps the retired id in ``late_awaits``
                # until the reply lands; the worker writes its spill before
                # that late reply. The test double blocks on an explicit
                # release barrier, so the spill cannot race the drain's
                # cleanup or multiply through retry attempts.
                self.fail_read_with_late_spill = False
                command = uuid4().hex
                spill = args["spill"]
                self.late_awaits.add(command)
                self.late_spill_targets.append(spill)
                self.late_spill_started.set()

                async def late_worker_spill() -> None:
                    await self.late_spill_release.wait()
                    await asyncio.to_thread(Path(spill).write_bytes, b"late-spill")
                    self.late_spill_writes.append(spill)
                    self.late_awaits.discard(command)
                    self.late_spill_written.set()

                asyncio.create_task(late_worker_spill())
                raise SessionError("native read failed")
            payload = self.files_by_path.get(args["path"])
            if payload is None:
                # The worker's typed gone-at-rest verdict mirrors its
                # read-time FileNotFoundError over the native file
                # registry.
                return {"outcome": "missing"}
            if args.get("file_key") is not None:
                # The worker measures an encrypted source before the
                # helper's whole-decrypt: the at-rest size is the
                # plaintext plus exactly the trailing auth tag, so a
                # source whose plaintext must exceed the cap reports the
                # bound without ever decrypting.
                try:
                    at_rest = await asyncio.to_thread(os.path.getsize, args["path"])
                except OSError:
                    at_rest = None
                if at_rest is not None and at_rest - 16 > args["cap"]:
                    return {"outcome": "verified", "size": at_rest - 16}
            # The worker caps its read one byte past the policy cap.
            payload = payload[: args["cap"] + 1]
            await asyncio.to_thread(Path(args["spill"]).write_bytes, payload)
            return {"outcome": "verified", "size": len(payload)}
        raise AssertionError(op)

    async def history_page(self, args):
        count = args.get("count", 64)
        before = args.get("before")
        if not before:
            return {
                "chatInfo": info(),
                "chatItems": deepcopy(self.rows[-count:]),
            }
        remaining = self.anchor_deletions.get(before)
        if remaining is not None:
            if remaining > 0:
                self.anchor_deletions[before] = remaining - 1
            else:
                # The counted anchor reads are served: the anchor row's
                # hard deletion lands between the last one and this read.
                self.rows = [
                    row for row in self.rows if row["meta"]["itemId"] != before
                ]
        if not any(row["meta"]["itemId"] == before for row in self.rows):
            # The store fails a `before` anchor whose row no longer
            # exists and the typed outcome carries the newest page.
            return {
                "anchor": "missing",
                "chatInfo": info(),
                "chatItems": deepcopy(self.rows[-count:]),
            }
        rows = self.rows[
            : next(
                i for i, row in enumerate(self.rows) if row["meta"]["itemId"] == before
            )
        ]
        return {"chatInfo": info(), "chatItems": deepcopy(rows[-count:])}

    def incoming(self, row):
        self.versions.setdefault(row["meta"]["itemId"], [baseline_version(row)])
        self.rows.append(row)
        self.events.append({"chatInfo": info(), "chatItem": row})
        self.wake.set()

    def incoming_event(self, native_event):
        # The worker queue stores the extracted AChatItem record, so a
        # completion event crosses this boundary in the record shape too.
        self.events.append(native_event["chatItem"])
        self.wake.set()

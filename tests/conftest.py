import asyncio
import logging
from copy import deepcopy
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from medre.core.contracts.adapter import AdapterContext
from medre.core.events.delivery import DeliveryAttemptProvenance
from medre.core.rendering.renderer import RenderingResult

from medre.adapters.simplexchat.config import SimplexChatConfig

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
        self.fail_send = False
        # A hard-deleted history row: the store stops returning it, and a
        # `before` pagination anchor naming it fails with the store's
        # chatItemNotFound. The count is the number of successful anchor
        # reads served before the deletion lands between two reads.
        self.anchor_deletions = {}

    async def start(self, **kwargs):
        pass

    async def stop(self):
        self.closed = True

    async def call(self, op, **args):
        self.calls.append((op, args))
        if op == "start":
            self.started = True
            return True
        if op == "history":
            assert (
                not self.started
            ), "History recovery must finish before reception starts"
            before = args.get("before")
            if not before:
                return {
                    "chatInfo": info(),
                    "chatItems": deepcopy(self.rows[-args["count"] :]),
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
                    "chatItems": deepcopy(self.rows[-args["count"] :]),
                }
            rows = self.rows[
                : next(
                    i
                    for i, row in enumerate(self.rows)
                    if row["meta"]["itemId"] == before
                )
            ]
            return {"chatInfo": info(), "chatItems": deepcopy(rows[-args["count"] :])}
        if op == "events":
            result, self.events = self.events, []
            return result
        if op == "quote_target":
            return True
        if op == "item_versions":
            stored = self.versions.get(args["item_id"])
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
            return {"outcome": "verified", "version": deepcopy(newest)}
        if op == "send":
            self.sent.append(args)
            if self.fail_send:
                raise RuntimeError("native outcome unknown")
            return [
                {
                    "chatInfo": info(),
                    "chatItem": item(
                        100,
                        chatDir={"type": "groupSnd"},
                        content={
                            "type": "sndMsgContent",
                            "msgContent": {"type": "text", "text": args["text"]},
                        },
                    ),
                }
            ]
        raise AssertionError(op)

    def incoming(self, row):
        self.versions.setdefault(row["meta"]["itemId"], [baseline_version(row)])
        self.rows.append(row)
        self.events.append({"chatInfo": info(), "chatItem": row})
        self.wake.set()

"""Own the official native client inside an independently terminable process."""

from __future__ import annotations

import asyncio
import json
import os
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

if TYPE_CHECKING:
    # Keep generated SDK type imports outside native worker startup; fake
    # boundary stubs and offline diagnostics need only the runtime ChatApi.
    from simplex_chat.types import T


async def ensure_group_link(api: Any, group_id: int) -> dict[str, Any]:
    """Create once or export the existing member-role link under the profile lease."""
    from simplex_chat.core import ChatAPIError

    if type(group_id) is not int or not 1 <= group_id <= 2**63 - 1:
        raise ValueError("Invalid native group identity")
    created = False
    try:
        record = await api.api_get_group_link(group_id)
    except ChatAPIError as exc:
        # Only authoritative absence authorizes creation. A failed read for
        # any other reason must not be interpreted as a missing link.
        if exc.store_error_type != "groupLinkNotFound":
            raise
        await api.api_create_group_link(group_id, "member")
        created = True
        record = await api.api_get_group_link(group_id)
    if record.get("acceptMemberRole") != "member":
        raise RuntimeError("Existing native group link does not grant member role")
    conn = record.get("connLinkContact") or {}
    link = conn.get("connShortLink") or conn.get("connFullLink")
    if not isinstance(link, str) or not link:
        raise RuntimeError("Native group link is unavailable")
    return {"created": created, "link": link}


async def quote_target_available(
    api: Any, *, user_id: int, chat_type: str, chat_id: int, item_id: int
) -> bool:
    """Check a retained parent through the native owner without sending bytes.

    Missing, deleted or mismatched native items select the sealed text fallback.
    A failed read is also safe to degrade; cancellation still stops the owner.
    """
    from .codec import chat_channel

    if chat_type not in {"group", "direct"} or any(
        type(value) is not int or not 1 <= value <= 2**63 - 1
        for value in (user_id, chat_id, item_id)
    ):
        raise ValueError("Invalid native quote scope")
    address = ("#" if chat_type == "group" else "@") + str(chat_id)
    try:
        response = await api.send_chat_cmd(f"/_get item info {address} {item_id}")
    except Exception:
        return False
    if not isinstance(response, dict) or response.get("type") != "chatItemInfo":
        return False
    user, record = response.get("user"), response.get("chatItem")
    if not isinstance(user, dict) or not isinstance(record, dict):
        return False
    native_user = user.get("userId")
    info, item = record.get("chatInfo"), record.get("chatItem")
    if not isinstance(info, dict) or not isinstance(item, dict):
        return False
    meta, content = item.get("meta"), item.get("content")
    if not isinstance(meta, dict) or not isinstance(content, dict):
        return False
    native_id = meta.get("itemId")
    return (
        type(native_user) is int
        and native_user == user_id
        and chat_channel(info)
        == f"{'group' if chat_type == 'group' else 'contact'}:{chat_id}"
        and type(native_id) is int
        and native_id == item_id
        and meta.get("itemDeleted") is None
        and content.get("type") in {"sndMsgContent", "rcvMsgContent"}
    )


async def chat_item_versions(
    api: Any, *, user_id: int, chat_type: str, chat_id: int, item_id: int
) -> dict[str, Any]:
    """Read one retained item's native version rows under a typed outcome.

    Version rows live in ``chat_item_versions``, not on event or history
    rows; the lookup therefore verifies active user, conversation and exact
    item identity before handing the rows on. ``verified`` carries exactly
    the newest of those rows — the adapter resolves only the max-id row,
    so the full list never crosses the wire (the one response-size
    exception to the recorded containment decision that otherwise leaves
    the session reader's line limit as the boundary; owner ruling
    2026-12-19) — together with the verified item's ``CIFile``, so the
    staged-send sweep reads the transfer status from the same verified
    exact-item snapshot instead of a paginated history page that can
    miss the item.
    ``absent`` is terminal: the store reports the item missing
    (``ChatAPIError.store_error_type == "chatItemNotFound"``) or a verified
    exact item is now deleted or moderated with no version rows left.
    ``unverified`` covers a failed read, every identity or shape
    mismatch, and a malformed ``itemVersions`` field — the pinned contract
    serializes the field as a list for every verified item (the native
    client synthesizes one row when the store holds none), so an omitted
    or non-list value is a malformed reply, never authoritative history —
    so the caller can keep the triggering row retryable instead of
    trusting a volatile ``updatedAt`` stamp. Any row whose
    ``chatItemVersionId`` is not a usable integer is the same malformed
    reply: the outcome stays ``unverified`` rather than silently dropping
    history the caller cannot distinguish from absence.
    """
    from .codec import chat_channel

    if chat_type not in {"group", "direct"} or any(
        type(value) is not int or not 1 <= value <= 2**63 - 1
        for value in (user_id, chat_id, item_id)
    ):
        raise ValueError("Invalid native item scope")
    address = ("#" if chat_type == "group" else "@") + str(chat_id)
    try:
        response = await api.send_chat_cmd(f"/_get item info {address} {item_id}")
    except Exception as exc:
        # The store's typed absence verdict rides ChatAPIError; the import
        # stays behind the availability probe so the fake boundary and
        # offline diagnostics need no native library.
        from .compat import HAS_SIMPLEXCHAT

        if HAS_SIMPLEXCHAT:
            from simplex_chat.core import ChatAPIError

            if (
                isinstance(exc, ChatAPIError)
                and exc.store_error_type == "chatItemNotFound"
            ):
                return {"outcome": "absent"}
        return {"outcome": "unverified"}
    if not isinstance(response, dict) or response.get("type") != "chatItemInfo":
        return {"outcome": "unverified"}
    user, record, record_info = (
        response.get("user"),
        response.get("chatItem"),
        response.get("chatItemInfo"),
    )
    if not isinstance(user, dict) or not isinstance(record, dict):
        return {"outcome": "unverified"}
    native_user = user.get("userId")
    info, item = record.get("chatInfo"), record.get("chatItem")
    if not isinstance(info, dict) or not isinstance(item, dict):
        return {"outcome": "unverified"}
    meta = item.get("meta")
    if not isinstance(meta, dict) or not isinstance(record_info, dict):
        return {"outcome": "unverified"}
    if not (
        type(native_user) is int
        and native_user == user_id
        and chat_channel(info)
        == f"{'group' if chat_type == 'group' else 'contact'}:{chat_id}"
        and type(meta.get("itemId")) is int
        and meta.get("itemId") == item_id
    ):
        return {"outcome": "unverified"}
    versions = record_info.get("itemVersions")
    if not isinstance(versions, list):
        # An omitted or non-list field is a malformed reply: treating it
        # as absence would drop the pending edit on broken data instead
        # of keeping it retryable.
        return {"outcome": "unverified"}
    if not versions:
        # A verified exact item whose row is deleted or moderated holds no
        # version rows: its history is terminal, never pending.
        marker = meta.get("itemDeleted")
        if isinstance(marker, dict) and marker.get("type") in {"deleted", "moderated"}:
            return {"outcome": "absent"}
        return {"outcome": "unverified"}
    newest: dict[str, Any] | None = None
    for row in versions:
        version_id = row.get("chatItemVersionId") if isinstance(row, dict) else None
        if type(version_id) is not int or not 1 <= version_id <= 2**63 - 1:
            return {"outcome": "unverified"}
        if newest is None or version_id > newest["chatItemVersionId"]:
            newest = row
    return {"outcome": "verified", "version": newest, "file": item.get("file")}


def _native_file_well_formed(file: Any) -> bool:
    """Whether one chat item's CIFile carries the identity the owner needs.

    The pinned 7.1.3 SDK types the field as ``{fileId, fileName, fileSize,
    fileStatus, fileProtocol, ...}``; a row without a usable integer id, a
    non-empty name, a nonnegative declared size and a tagged status is
    malformed wire data and stays out of the owner's queue.
    """
    if not isinstance(file, dict):
        return False
    file_id = file.get("fileId")
    if type(file_id) is not int or not 1 <= file_id <= 2**63 - 1:
        return False
    if not isinstance(file.get("fileName"), str) or not file["fileName"]:
        return False
    file_size = file.get("fileSize")
    if type(file_size) is not int or file_size < 0:
        return False
    status = file.get("fileStatus")
    return isinstance(status, dict) and isinstance(status.get("type"), str)


# CryptoFile's at-rest layout ends in one auth tag (simplexmq
# ``Crypto/File.hs`` readFile splits off ``authTagSize``), and the
# secretBox stream beneath adds no padding, so the file size minus this
# tag is exactly the plaintext size the read would decrypt.
_AT_REST_AUTH_TAG_BYTES = 16


async def receive_file(api: Any, *, file_id: int, destination: str) -> dict[str, Any]:
    """Accept one native file transfer into a controlled destination path.

    The command string is the SDK's own ``ReceiveFile`` serialization; the
    destination argument keeps received bytes inside the adapter's state
    directory instead of the client's default files folder. ``accepted``
    starts the client-managed chunked transfer; the owner learns the
    outcome through the later ``rcvFileComplete`` event, so this call never
    waits on the network.
    """
    from simplex_chat.types import CC

    if type(file_id) is not int or not 1 <= file_id <= 2**63 - 1:
        raise ValueError("Invalid native file identity")
    if not isinstance(destination, str) or not os.path.isabs(destination):
        raise ValueError("Invalid native file destination")
    try:
        response = await api.send_chat_cmd(
            CC.ReceiveFile_cmd_string(
                {"fileId": file_id, "userApprovedRelays": True, "filePath": destination}
            )
        )
    except Exception:
        # A rejected acceptance is a typed outcome, never a session-killing
        # command failure: the owner retries with its own budget.
        return {"outcome": "failed"}
    if isinstance(response, dict) and response.get("type") == "rcvFileAccepted":
        return {"outcome": "accepted"}
    if (
        isinstance(response, dict)
        and response.get("type") == "rcvFileAcceptedSndCancelled"
    ):
        return {"outcome": "cancelled"}
    return {"outcome": "failed"}


def _read_capped(path: str, size: int) -> bytes:
    """Read at most *size* bytes from one plain at-rest source."""
    with open(path, "rb") as file:
        return file.read(size)


async def read_file(
    api: Any,
    *,
    path: str,
    spill: str,
    file_key: str | None = None,
    file_nonce: str | None = None,
    cap: int,
) -> dict[str, Any]:
    """Read one completed native file's plaintext bytes to a spill path.

    At-rest encrypted sources go through the SDK's ``chat_read_file``
    helper with the completed item's crypto arguments; plain sources are
    read directly. Bytes never cross the RPC line — the reply reports only
    the measured size and the spill path the caller consumes and removes.
    The read is bounded one byte past *cap*: an at-rest file larger than
    the policy cap moves at most that window through the spill, so a
    lying declared size cannot walk the whole file across the worker
    (at-rest encrypted sources still decrypt whole inside the SDK helper;
    the bound covers everything the worker retains or spills). A
    gone-at-rest source reports the typed ``missing`` outcome so the
    owner can terminate permanently; every other read failure reports
    ``failed`` and stays the owner's transient classification.
    """
    del api
    if not isinstance(path, str) or not os.path.isabs(path):
        raise ValueError("Invalid native file path")
    if not isinstance(spill, str) or not os.path.isabs(spill):
        raise ValueError("Invalid native spill path")
    if (file_key is None) != (file_nonce is None):
        raise ValueError("Invalid native file crypto scope")
    if type(cap) is not int or cap <= 0:
        raise ValueError("Invalid native file read cap")
    if not await asyncio.to_thread(os.path.exists, path):
        # A gone-at-rest source is a typed verdict, not a read failure:
        # the owner terminates it permanently instead of spending the
        # bounded retry budget on a file that will not return.
        return {"outcome": "missing"}
    try:
        if file_key is not None:
            # The SDK helper decrypts whole — the pinned ``chatReadFile``
            # reads the entire CryptoFile before returning — so the slice
            # below bounds only what this worker keeps, never what the
            # helper allocates. The at-rest size is the plaintext plus
            # exactly the trailing auth tag, so it bounds that
            # allocation: a source whose plaintext must exceed the cap is
            # measured here and never decrypts, and a smaller one
            # allocates at most the cap inside the helper.
            at_rest = await asyncio.to_thread(os.path.getsize, path)
            if at_rest > cap + _AT_REST_AUTH_TAG_BYTES:
                return {
                    "outcome": "verified",
                    "size": at_rest - _AT_REST_AUTH_TAG_BYTES,
                }
            from simplex_chat import core

            data = await core.chat_read_file(
                path, {"fileKey": file_key, "fileNonce": file_nonce}
            )
            data = data[: cap + 1]
        else:
            data = await asyncio.to_thread(_read_capped, path, cap + 1)
    except FileNotFoundError:
        # The source vanished between the existence check and the read.
        return {"outcome": "missing"}
    except Exception:
        # An unreadable at-rest file is a typed outcome the owner
        # classifies; it must not surface as a failed command.
        return {"outcome": "failed"}
    try:
        await asyncio.to_thread(Path(spill).write_bytes, data)
    except Exception:
        # A spill write failure — a lost scratch parent, a full disk —
        # says nothing about the source, which the read above proved
        # present: ``failed`` keeps the owner's retry alive instead of
        # terminating the record permanently as a missing source.
        return {"outcome": "failed"}
    return {"outcome": "verified", "size": len(data)}


async def chat_history_page(
    api: Any, *, chat_type: str, chat_id: int, before: int | None, count: int
) -> dict[str, Any]:
    """Read one chat history page under a typed missing-anchor outcome.

    Pagination anchors name a retained row: the store resolves the
    ``before`` item before slicing the page below it, so a hard-deleted
    anchor row fails the read with ``ChatAPIError.store_error_type ==
    "chatItemNotFound"``. The typed ``anchor_missing`` outcome carries
    the newest page with it, so the caller can re-derive its walk instead
    of aborting; every other read failure and a malformed page response
    stay errors the session reports.
    """
    if chat_type not in {"group", "direct"} or any(
        type(value) is not int or not 1 <= value <= 2**63 - 1
        for value in (chat_id, count)
    ):
        raise ValueError("Invalid native history scope")
    if before is not None and (type(before) is not int or not 1 <= before <= 2**63 - 1):
        raise ValueError("Invalid native history anchor")
    if before is None:
        return await api.api_get_chat(chat_type, chat_id, count)
    address = ("#" if chat_type == "group" else "@") + str(chat_id)
    try:
        response = await api.send_chat_cmd(
            f"/_get chat {address} before={before} count={count}"
        )
    except Exception as exc:
        # The store's typed absence verdict rides ChatAPIError; the import
        # stays behind the availability probe so the fake boundary and
        # offline diagnostics need no native library.
        from .compat import HAS_SIMPLEXCHAT

        if HAS_SIMPLEXCHAT:
            from simplex_chat.core import ChatAPIError

            if (
                isinstance(exc, ChatAPIError)
                and exc.store_error_type == "chatItemNotFound"
            ):
                newest = await api.api_get_chat(chat_type, chat_id, count)
                return {"anchor": "missing", **newest}
        raise
    if not isinstance(response, dict) or response.get("type") != "apiChat":
        raise RuntimeError("Unexpected native history response")
    return response["chat"]


def _moderated_post_state(marked: dict[str, Any]) -> bool:
    """Whether one deletion post-state row carries the moderated marker.

    Moderation-at-arrival rides the same event: the pinned client creates
    the item already marked when full delete is disabled (Subscriber.hs
    applyModeration marks the freshly created row and emits the same
    ``chatItemsDeleted`` with ``byUser=False``) and rewrites it to the
    moderated content at creation when enabled, and a marked post-state
    row alone cannot prove the item was visible before. The worker
    therefore excludes moderated post-states from live deletion ingress;
    moderation deletions of previously admitted items recover through
    restart history instead, where the admission ledger proves prior
    visibility.
    """
    item = marked.get("chatItem")
    meta = item.get("meta") if isinstance(item, dict) else None
    marker = meta.get("itemDeleted") if isinstance(meta, dict) else None
    return isinstance(marker, dict) and marker.get("type") == "moderated"


class NativeEvents:
    """Bound both native event count and serialized IPC memory."""

    def __init__(self, user_id: int, chats: list[str]) -> None:
        self.user_id, self.chats = user_id, frozenset(chats)
        self.records: list[tuple[dict[str, Any], int]] = []
        self.size = 0

    def feed(self, event: dict[str, Any]) -> bool:
        from .codec import chat_channel

        kind = event.get("type")
        if kind == "newChatItems":
            rows, deletions = event["chatItems"], False
        elif kind == "rcvFileComplete":
            # A completed transfer: the finished AChatItem re-enters the
            # same record path as an ordinary received row, so the owner's
            # decode and admission see one shape for both arrival routes.
            record = event.get("chatItem")
            rows, deletions = ([record] if isinstance(record, dict) else []), False
        elif kind == "chatItemUpdated":
            if event["chatItem"]["chatItem"]["meta"].get("itemEdited") is not True:
                return False
            rows, deletions = [event["chatItem"]], False
        elif kind == "chatItemsDeleted":
            # Only remote deletions (byUser=False) are source-side mutations;
            # byUser=True rows remove a local received copy or expire a timed
            # item. groupChatItemsDeleted carries bare IDs without rows and
            # ChatItemsStatusesUpdated is delivery-status feedback, so
            # neither is forwarded to canonical mutation decode.
            if event.get("byUser") is not False:
                return False
            # Forward each deletion's post-state row: deletedChatItem holds
            # the pre-deletion item (original content, no marker), while
            # toChatItem is the item marked deleted in CIMeta. Moderated
            # post-states stay out: the same event shape also carries
            # moderation-at-arrival rows with no prior-visibility evidence, so
            # their live admission would fabricate deletions of messages
            # core never saw. byUser=False hard-deletes (full-delete
            # contacts) remove the row entirely and have no post-state, so
            # with no marked item left to decode those entries are dropped
            # deliberately.
            rows, deletions = (
                [
                    marked
                    for deletion in event["chatItemDeletions"]
                    if (marked := deletion.get("toChatItem")) is not None
                    and not _moderated_post_state(marked)
                ],
                True,
            )
        else:
            return False
        user_id = event["user"]["userId"]
        if type(user_id) is not int:
            raise ValueError("Malformed native user identity")
        if user_id != self.user_id:
            return False
        added = False
        for record in rows:
            if chat_channel(record["chatInfo"]) not in self.chats:
                continue
            item = record["chatItem"]
            content = item["content"]
            if deletions:
                # Marked-deleted rows keep their original received content;
                # full-delete moderation rewrites it to rcvModerated.
                if content.get("type") not in {"rcvMsgContent", "rcvModerated"}:
                    continue
            elif content.get("type") != "rcvMsgContent":
                continue
            elif item.get("file") is not None:
                # A received file carrier rides its CIFile: identity,
                # declared size and status live there, and the message
                # text is its caption. Well-formed rows always forward;
                # the owner decides acceptance, terminal shapes and
                # admission.
                if not _native_file_well_formed(item["file"]):
                    continue
            elif content["msgContent"].get("type") != "text":
                continue
            size = len(json.dumps(record).encode("utf-8"))
            if len(self.records) >= 256 or self.size + size > 1024 * 1024:
                raise RuntimeError("Native ingress buffer overflow")
            self.records.append((record, size))
            self.size += size
            added = True
        return added

    def take(self) -> list[dict[str, Any]]:
        rows = self.records[:32]
        del self.records[:32]
        self.size -= sum(size for _, size in rows)
        return [record for record, _ in rows]


def emit(**data: Any) -> None:
    print("SXRPC " + json.dumps(data, separators=(",", ":")), flush=True)


@dataclass
class WorkerRuntime:
    """Mutable worker-loop state shared by the command dispatch and the drain."""

    queue: NativeEvents
    settings: dict[str, Any]
    connected: bool = False
    secondary: bool = False


async def run_command(
    api: Any, runtime: WorkerRuntime, user: Any, command: dict[str, Any]
) -> object:
    """Execute one decoded native command and return its reply payload.

    The dispatch is the worker's whole native surface: every operation
    validates its arguments here before the loop reports the reply, so a
    malformed or unsupported command fails its own result line instead of
    the worker.
    """
    operation, args = command["op"], command.get("args", {})
    if operation == "start":
        if runtime.secondary:
            await api.send_chat_cmd("/_stop")
            runtime.secondary = False
        await api.start_chat()
        return True
    if operation == "history":
        return await chat_history_page(
            api,
            chat_type=args["chat_type"],
            chat_id=args["chat_id"],
            before=args.get("before"),
            count=args.get("count", 64),
        )
    if operation == "file_status":
        # One staged-source probe: the same bounded page read as history,
        # but legitimate after reception started — the owner's sweep
        # consults it only for rows whose send never resolved to a native
        # identity; identity-bearing rows verify through the exact
        # item-versions lookup above.
        return await chat_history_page(
            api,
            chat_type=args["chat_type"],
            chat_id=args["chat_id"],
            before=args["before"],
            count=args.get("count", 64),
        )
    if operation == "events":
        result: object = runtime.queue.take()
        if runtime.queue.records:
            emit(kind="wake")
        return result
    if operation == "connection_status":
        return runtime.connected
    if operation == "quote_target":
        return await quote_target_available(
            api,
            user_id=runtime.settings["user_id"],
            chat_type=args["chat_type"],
            chat_id=args["chat_id"],
            item_id=args["item_id"],
        )
    if operation == "item_versions":
        return await chat_item_versions(
            api,
            user_id=runtime.settings["user_id"],
            chat_type=args["chat_type"],
            chat_id=args["chat_id"],
            item_id=args["item_id"],
        )
    if operation == "receive_file":
        return await receive_file(
            api,
            file_id=args["file_id"],
            destination=args["destination"],
        )
    if operation == "read_file":
        return await read_file(
            api,
            path=args["path"],
            spill=args["spill"],
            file_key=args.get("file_key"),
            file_nonce=args.get("file_nonce"),
            cap=args["cap"],
        )
    if operation == "send":
        quote = args.get("quoted_item_id")
        if quote is not None and (
            type(quote) is not int or not 1 <= quote <= 2**63 - 1
        ):
            raise ValueError("Invalid native quoted item identity")
        composed: dict[str, Any] = {
            "msgContent": {"type": "text", "text": args["text"]},
            "mentions": {},
        }
        if quote is not None:
            composed["quotedItemId"] = quote
        file_path = args.get("file_path")
        if file_path is not None:
            # Files are sent as part of the message: the
            # staged file rides ComposedMessage.fileSource
            # and the caption rides msgContent.
            if not isinstance(file_path, str) or not os.path.isabs(file_path):
                raise ValueError("Invalid native file source")
            composed["msgContent"] = {
                "type": "file",
                "text": args["text"],
            }
            composed["fileSource"] = {"filePath": file_path}
        return await api.api_send_messages(
            {"chatType": args["chat_type"], "chatId": args["chat_id"]},
            [cast("T.ComposedMessage", composed)],
        )
    if operation == "groups":
        return await api.api_list_groups(user["userId"])
    if operation == "contacts":
        return await api.api_list_contacts(user["userId"])
    if operation == "new_group":
        return await api.api_new_group(
            user["userId"],
            {"displayName": args["name"], "fullName": ""},
        )
    if operation == "accept_group":
        return await api.api_join_group(args["group_id"])
    if operation == "join":
        runtime.connected = False
        return await api.api_connect_active_user(args["link"])
    if operation == "create_address":
        user_id = user["userId"]
        created = await api.api_get_user_address(user_id) is None
        if created:
            await api.api_create_user_address(user_id)
        # acceptIncognito controls the accepting bot's profile,
        # not admission of an incognito remote peer.
        await api.api_set_address_settings(
            user_id,
            {
                "businessAddress": False,
                "autoAccept": {"acceptIncognito": False},
            },
        )
        record = await api.api_get_user_address(user_id)
        address_settings = (record or {}).get("addressSettings") or {}
        auto_accept = address_settings.get("autoAccept") or {}
        if (
            address_settings.get("businessAddress") is not False
            or auto_accept.get("acceptIncognito") is not False
        ):
            raise RuntimeError("Native address settings were not confirmed")
        conn = (record or {}).get("connLinkContact") or {}
        address_link = conn.get("connFullLink")
        if not isinstance(address_link, str) or not address_link:
            raise RuntimeError("Native address link is unavailable")
        return {"created": created, "link": address_link}
    if operation == "create_group_link":
        return await ensure_group_link(api, args["group_id"])
    raise ValueError("Unsupported native operation")


async def main() -> None:
    os.umask(0o077)
    settings = json.loads(await asyncio.to_thread(sys.stdin.readline))
    from simplex_chat import ChatApi, MigrationConfirmation, SqliteDb

    api = await ChatApi.init(
        SqliteDb(settings["database_prefix"], settings["database_key"]),
        confirm=MigrationConfirmation.YES_UP,
    )
    runtime = WorkerRuntime(
        queue=NativeEvents(settings["user_id"], settings["chats"]),
        settings=settings,
    )
    try:
        user = await api.api_get_active_user()
        if user is None and settings.get("create_name"):
            user = await api.api_create_active_user(
                {
                    "displayName": settings["create_name"],
                    "fullName": "",
                    "peerType": "bot",
                }
            )
        if user is not None:
            response = await api.send_chat_cmd("/_start main=off snd_files=off")
            if response.get("type") not in {"chatStarted", "chatRunning"}:
                raise RuntimeError("Secondary controller rejected")
            runtime.secondary = True
        emit(kind="ready", user_id=user["userId"] if user else None)

        async def drain() -> None:
            try:
                while True:
                    event = await api.recv_chat_event(wait_us=100_000)
                    if not event:
                        continue
                    if (
                        event.get("type") in {"contactConnected", "userJoinedGroup"}
                        and event["user"]["userId"] == runtime.settings["user_id"]
                    ):
                        runtime.connected = True
                        emit(kind="wake")
                    if runtime.queue.feed(event):
                        emit(kind="wake")
            except Exception:
                # A blocked stdin reader may outlive TaskGroup cancellation.
                # Notify the owner immediately so it closes stdin and reaps us.
                emit(kind="fatal", error="native_event_stream_failed")
                raise

        async with asyncio.TaskGroup() as tasks:
            events = tasks.create_task(drain())
            while line := await asyncio.to_thread(sys.stdin.readline):
                command = json.loads(line)
                if command["op"] == "close":
                    events.cancel()
                    break
                try:
                    result = await run_command(api, runtime, user, command)
                    emit(kind="result", id=command["id"], result=result)
                except Exception:
                    # Native errors can contain connection links, keys, or content.
                    emit(kind="result", id=command["id"], error="native_command_failed")
            events.cancel()
    finally:
        try:
            if api.started or runtime.secondary:
                await api.send_chat_cmd("/_stop")
        finally:
            await api.close()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except Exception:
        emit(kind="fatal", error="native_worker_failed")
        raise SystemExit(1) from None

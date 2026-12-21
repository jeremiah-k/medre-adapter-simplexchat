"""Normalize the official API's group/direct chat items without global identities."""

from __future__ import annotations

import re
from collections.abc import Mapping
from datetime import datetime, timezone
from typing import Any
from uuid import NAMESPACE_URL, uuid5

from medre.core.events.attachments import AttachmentDescriptor
from medre.core.events.canonical import CanonicalEvent, EventRelation, NativeRef
from medre.core.events.metadata import EventMetadata, NativeMetadata, TransportMetadata

from .config import SimplexChatConfig, plain_text

#: Native ``msgContent`` types that identify a file carrier's media kind.
#: Every other carrier type decodes as a plain ``file`` descriptor.
_FILE_CONTENT_KINDS = {
    "image": "image",
    "video": "video",
    "voice": "audio",
}


def _file_identity(
    native_file: Any, content_type: Any
) -> tuple[int, str, int, str] | None:
    """Return one received file carrier's identity tuple, or ``None``.

    Validates the fields every canonical file event needs — usable id,
    non-empty name, nonnegative declared size — and resolves the media
    kind from the carrier's ``msgContent`` type. The transfer status, the
    at-rest source and the crypto material stay out of identity.
    """
    if not isinstance(native_file, Mapping):
        return None
    file_id = native_file.get("fileId")
    if (
        isinstance(file_id, bool)
        or not isinstance(file_id, int)
        or not 1 <= file_id <= 2**63 - 1
    ):
        return None
    file_name = native_file.get("fileName")
    if not isinstance(file_name, str) or not file_name:
        return None
    file_size = native_file.get("fileSize")
    if isinstance(file_size, bool) or not isinstance(file_size, int) or file_size < 0:
        return None
    if not isinstance(content_type, str):
        content_type = ""
    kind = _FILE_CONTENT_KINDS.get(content_type, "file")
    return file_id, file_name, file_size, kind


def _completed_transfer(native_file: Mapping[str, Any]) -> tuple[str, str] | None:
    """Return ``(file_path, status)`` for one completed, readable transfer.

    Only ``rcvComplete`` carriers with a usable at-rest source path
    qualify; invitations and mid-transfer rows return ``None``.
    """
    status = native_file.get("fileStatus")
    if not isinstance(status, Mapping) or status.get("type") != "rcvComplete":
        return None
    source = native_file.get("fileSource")
    file_path = source.get("filePath") if isinstance(source, Mapping) else None
    if not isinstance(file_path, str) or not file_path:
        return None
    return file_path, status["type"]


def _mapping(value: object) -> Mapping[str, Any]:
    return value if isinstance(value, Mapping) else {}


def _display_name(value: object) -> str | None:
    """Accept one printable SDK profile name; return None instead of inventing."""
    if (
        isinstance(value, str)
        and plain_text(value)
        and value.strip()
        and value.isprintable()
    ):
        return value
    return None


def _event_timestamp(value: object) -> datetime | None:
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if parsed.tzinfo is None:
            return None
        # The UTC normalization itself can leave the datetime range (for
        # example year 1 with a positive offset), so it shares the guard:
        # an out-of-range stamp is rejected, never raised into the live
        # loop where it would strand the pending record.
        return parsed.astimezone(timezone.utc)
    except (ValueError, OverflowError):
        return None


_MSG_VERIFIED_SIGNATURE: dict[str, bool | None] = {
    "verified": True,
    "sig_missing": False,
    # Signed without a verifiable key: signature validity stays unknown.
    "signed_no_key": None,
}


def _msg_verified(value: object) -> str | None:
    """Normalize one SDK ``msgVerified`` verdict; unknown shapes stay absent."""
    if not isinstance(value, Mapping):
        return None
    kind = value.get("type")
    if kind == "signed":
        if value.get("sigStatus") == "verified":
            return "verified"
        if value.get("sigStatus") == "signedNoKey":
            return "signed_no_key"
        return None
    if kind == "sigMissing":
        return "sig_missing"
    return None


def chat_channel(info: Mapping[str, Any]) -> str | None:
    if not isinstance(info, Mapping):
        return None
    kind = info.get("type")
    if kind == "group":
        number = _mapping(info.get("groupInfo")).get("groupId")
        prefix = "group"
    elif kind == "direct":
        number = _mapping(info.get("contact")).get("contactId")
        prefix = "contact"
    else:
        return None
    if type(number) is not int or not 1 <= number <= 2**63 - 1:
        return None
    return f"{prefix}:{number}"


class SimplexChatCodec:
    def __init__(self, config: SimplexChatConfig, profile: str) -> None:
        self.config, self.profile = config, profile

    def reference(self, channel: str, item_id: int) -> str:
        return f"{self.profile}:user:{self.config.user_id}:{channel}:item:{item_id}"

    def mutation_kind(self, meta: Mapping[str, Any]) -> str | None:
        """Classify one native row's source-side mutation vocabulary.

        Deleted rows finalize under the fixed ``deleted`` revision; edited
        rows carry no admission revision of their own — the owner resolves
        the item's monotonic native version id through the item-info lookup
        because ``chat_items.updated_at`` is volatile (the native client
        bumps it on reads). Rows without a mutation marker return ``None``.
        """
        if not isinstance(meta, Mapping):
            return None
        if isinstance(meta.get("itemDeleted"), Mapping):
            return "deleted"
        if meta.get("itemEdited") is True:
            return "edited"
        return None

    def edit_eligible(self, info: Mapping[str, Any], item: Mapping[str, Any]) -> bool:
        """Version-independent edited-row gates, kept in step with decode.

        An edited row whose identity, direction or visibility fails these
        gates can never decode as ``message.edited``. Callers must apply
        them before the item-version lookup: the lookup is a native round
        trip whose unverified outcome would otherwise strand live
        admission behind a row that no version row can fix. Decode
        consults the same gates so the two cannot disagree.
        """
        if not isinstance(info, Mapping) or not isinstance(item, Mapping):
            return False
        if chat_channel(info) not in self.config.chats:
            return False
        content, meta, direction = (
            _mapping(item.get("content")),
            _mapping(item.get("meta")),
            _mapping(item.get("chatDir")),
        )
        item_id = meta.get("itemId")
        if type(item_id) is not int or not 1 <= item_id <= 2**63 - 1:
            return False
        if self.mutation_kind(meta) != "edited":
            return False
        if (
            content.get("type") != "rcvMsgContent"
            or meta.get("itemLive") is True
            or item.get("file") is not None
        ):
            return False
        if info.get("type") == "group":
            scope = _mapping(info.get("groupChatScope"))
            if scope and scope.get("type") != "main":
                return False
            member = _mapping(direction.get("groupMember"))
            sender_id = member.get("groupMemberId")
            return (
                direction.get("type") == "groupRcv"
                and type(sender_id) is int
                and sender_id > 0
                and member.get("blockedByAdmin") is False
                and _mapping(member.get("memberSettings")).get("showMessages")
                is not False
            )
        return direction.get("type") == "directRcv"

    def quote_item_id(self, channel: str, native_ref: str) -> int | None:
        """Parse one current-profile, current-user, current-chat native reference.

        The prefix comes from the active profile lease, never from a caller's
        claim. Do not accept lookalike IDs, leading zeros or another chat.
        """
        prefix = f"{self.profile}:user:{self.config.user_id}:{channel}:item:"
        if not isinstance(native_ref, str) or not native_ref.startswith(prefix):
            return None
        value = native_ref[len(prefix) :]
        if not re.fullmatch(r"[1-9][0-9]{0,18}", value):
            return None
        item_id = int(value)
        return item_id if item_id <= 2**63 - 1 else None

    def decode(
        self,
        info: Mapping[str, Any],
        item: Mapping[str, Any],
        *,
        version: Mapping[str, Any] | None = None,
        created_replay: bool = False,
        file_only_reason: str | None = None,
    ) -> CanonicalEvent | None:
        if not isinstance(info, Mapping) or not isinstance(item, Mapping):
            return None
        channel = chat_channel(info)
        if channel not in self.config.chats:
            return None
        content, meta, direction = (
            _mapping(item.get("content")),
            _mapping(item.get("meta")),
            _mapping(item.get("chatDir")),
        )
        message = _mapping(content.get("msgContent"))
        item_id = meta.get("itemId")
        if type(item_id) is not int or not 1 <= item_id <= 2**63 - 1:
            return None
        kind = self.mutation_kind(meta)
        completed: tuple[int, str, int, str | None, str] | None = None
        deleted = kind == "deleted"
        timestamp_source: object = meta.get("itemTs")
        if created_replay and kind == "edited":
            # Created-replay admission: the recovery walk scheduled this
            # item as a new message and the store re-read edit-shaped
            # before the replay read, so the carried decision admits the
            # created message it scheduled. The identity, direction and
            # policy gates are the edit row's — the store's current shape
            # for the item — and the body comes from the resolved version
            # row, while the event keeps the row's original creation
            # timestamp.
            if not self.edit_eligible(info, item) or not isinstance(version, Mapping):
                return None
            replay_content = _mapping(version.get("msgContent"))
            if replay_content.get("type") != "text":
                return None
            event_kind = "message.created"
            text = replay_content.get("text")
        elif kind is None:
            native_file = item.get("file")
            if native_file is not None:
                # A received file carrier: only a completed transfer with
                # usable identity decodes, and only as message.file. The
                # caption is the message text; the descriptor starts in the
                # declared (retention-pending) form. Descriptor-only
                # admissions name a stable unavailable reason instead and
                # skip the completion gates — an invitation the runtime
                # will not fetch still admits honestly.
                identity = _file_identity(native_file, message.get("type"))
                if identity is None:
                    # A carrier without a usable file identity is malformed
                    # wire data: reject it before the completion check,
                    # whose status and source reads assume the identity's
                    # mapping shape.
                    return None
                if file_only_reason is None:
                    transfer = _completed_transfer(native_file)
                    file_path = transfer[0] if transfer is not None else None
                else:
                    transfer = None
                    file_path = None
                if (
                    content.get("type") != "rcvMsgContent"
                    or (file_only_reason is None and transfer is None)
                    or meta.get("itemEdited") is not False
                    or meta.get("itemDeleted") is not None
                    or meta.get("itemLive") is True
                ):
                    return None
                file_id, file_name, file_size, file_kind = identity
                completed = (file_id, file_name, file_size, file_path, file_kind)
                event_kind = "message.file"
            elif (
                content.get("type") != "rcvMsgContent"
                or message.get("type") != "text"
                or meta.get("itemEdited") is not False
                or meta.get("itemDeleted") is not None
                or meta.get("itemLive") is True
            ):
                return None
            else:
                event_kind = "message.created"
        elif deleted:
            # Source-side deletion vocabulary only: blocked/blockedByAdmin
            # rows change this profile's local visibility, not the source.
            # A marked-deleted row keeps its original received content;
            # full-delete moderation rewrites it to rcvModerated.
            if (
                content.get("type") not in {"rcvMsgContent", "rcvModerated"}
                or meta.get("itemLive") is True
                or item.get("file") is not None
                or meta["itemDeleted"].get("type") not in {"deleted", "moderated"}
            ):
                return None
            event_kind, suffix = "message.deleted", ":deleted"
            timestamp_source = meta["itemDeleted"].get("deletedTs") or meta.get(
                "updatedAt"
            )
        else:
            # The feed or history row supplies only identity, direction,
            # sender metadata and policy gates; the edit body comes from the
            # resolved version row's msgContent, so a stale row text can
            # never decode under a fresher version and a non-text version
            # never decodes as message.edited.
            if not self.edit_eligible(info, item) or not isinstance(version, Mapping):
                return None
            version_content = _mapping(version.get("msgContent"))
            version_id = version.get("chatItemVersionId")
            if (
                version_content.get("type") != "text"
                or type(version_id) is not int
                or not 1 <= version_id <= 2**63 - 1
            ):
                return None
            event_kind = "message.edited"
            suffix = f":edited:v{version_id}"
            timestamp_source = version.get("itemVersionTs")
            text = version_content.get("text")
        if event_kind == "message.edited":
            text = version_content.get("text")
        elif not created_replay:
            # A created-replay row's text came from its resolved version
            # row; a plain created or deleted row reads its own body.
            text = message.get("text")
        if event_kind == "message.file":
            # A file caption may be empty and is not the text budget's
            # subject; control characters stay rejected.
            if not plain_text(text):
                return None
        elif event_kind != "message.deleted" and (
            not plain_text(text)
            or not text.strip()
            or len(text.encode()) > self.config.max_text_bytes
        ):
            return None
        if info["type"] == "group":
            scope = _mapping(info.get("groupChatScope"))
            if scope and scope.get("type") != "main":
                return None
            member = _mapping(direction.get("groupMember"))
            sender_id = member.get("groupMemberId")
            if (
                direction.get("type") != "groupRcv"
                or type(sender_id) is not int
                or sender_id <= 0
                or member.get("blockedByAdmin") is not False
                or _mapping(member.get("memberSettings")).get("showMessages") is False
            ):
                return None
            sender = f"{self.profile}:user:{self.config.user_id}:{channel}:member:{sender_id}"
            label = member.get("localDisplayName")
            member_profile = _mapping(member.get("memberProfile"))
            member_id = member.get("memberId")
            member_role = member.get("memberRole")
        else:
            if direction.get("type") != "directRcv":
                return None
            contact = _mapping(info["contact"])
            sender = f"{self.profile}:user:{self.config.user_id}:{channel}"
            label = contact.get("localDisplayName")
            member_profile = _mapping(contact.get("profile"))
            member_id = None
            member_role = None
        timestamp = _event_timestamp(timestamp_source)
        if timestamp is None:
            return None
        reference = self.reference(channel, item_id)
        if event_kind in {"message.created", "message.file"}:
            mutation_reference = reference
            quote = item.get("quotedItem")
            relations: tuple[EventRelation, ...] = ()
            if (
                isinstance(quote, Mapping)
                and type(quote.get("itemId")) is int
                and quote["itemId"] > 0
            ):
                quoted_text = _mapping(quote.get("content")).get("text")
                relations = (
                    EventRelation(
                        "reply",
                        None,
                        NativeRef(
                            self.config.adapter_id,
                            channel,
                            self.reference(channel, quote["itemId"]),
                        ),
                        None,
                        quoted_text if plain_text(quoted_text) else None,
                    ),
                )
        else:
            mutation_reference = reference + suffix
            relations = (
                EventRelation(
                    "edit" if event_kind == "message.edited" else "delete",
                    None,
                    NativeRef(self.config.adapter_id, channel, reference),
                    None,
                    None,
                ),
            )
        payload: dict[str, object]
        if event_kind == "message.deleted":
            payload = {}
        elif event_kind == "message.file":
            assert completed is not None
            file_id, file_name, file_size, file_path, file_kind = completed
            descriptor = AttachmentDescriptor(
                kind=file_kind,
                filename=file_name,
                size_bytes=file_size,
            )
            payload = {
                "body": text,
                "attachment": (
                    descriptor.to_declared_payload()
                    if file_only_reason is None
                    else descriptor.with_unavailable(file_only_reason).to_payload()
                ),
            }
        else:
            payload = {"body": text}
        label = _display_name(label) or sender
        display_name = _display_name(member_profile.get("displayName"))
        full_name = _display_name(member_profile.get("fullName"))
        msg_verified = _msg_verified(meta.get("msgVerified"))
        user_mention = meta.get("userMention")
        has_link = meta.get("hasLink")
        native: dict[str, object] = {
            "schema_version": 1,
            "profile_id": self.profile,
            "user_id": self.config.user_id,
            "conversation": channel,
            "item_id": item_id,
            "sender_label": label,
        }
        if display_name is not None:
            native["sender_display_name"] = display_name
        if full_name is not None:
            native["sender_full_name"] = full_name
        if isinstance(member_id, str) and member_id and plain_text(member_id):
            native["member_id"] = member_id
        if (
            isinstance(member_role, str)
            and 1 <= len(member_role) <= 32
            and plain_text(member_role)
        ):
            native["member_role"] = member_role
        if msg_verified is not None:
            native["msg_verified"] = msg_verified
        if type(user_mention) is bool:
            native["user_mention"] = user_mention
        if type(has_link) is bool:
            native["has_link"] = has_link
        public_facts: dict[str, object] = {}
        if msg_verified is not None:
            public_facts["msg_verified"] = msg_verified
        if isinstance(native.get("member_role"), str):
            public_facts["member_role"] = native["member_role"]
        if public_facts:
            native["public_facts"] = public_facts
        if completed is not None:
            file_id, file_name, file_size, file_path, file_kind = completed
            # Adapter-owned locator facts for the acquisition step. At-rest
            # crypto arguments stay in the native row and never enter the
            # canonical namespace.
            projection: dict[str, object] = {
                "kind": file_kind,
                "file_id": file_id,
                "file_name": file_name,
                "file_size": file_size,
            }
            if file_path:
                projection["file_path"] = file_path
            native["file"] = projection
        return CanonicalEvent(
            event_id=str(
                uuid5(
                    NAMESPACE_URL,
                    f"medre:{self.config.adapter_id}:{mutation_reference}",
                )
            ),
            event_kind=event_kind,
            schema_version=1,
            timestamp=timestamp,
            source_adapter=self.config.adapter_id,
            source_transport_id=sender,
            source_channel_id=channel,
            parent_event_id=None,
            lineage=(),
            relations=relations,
            payload=payload,
            source_native_ref=NativeRef(
                self.config.adapter_id, channel, mutation_reference
            ),
            metadata=EventMetadata(
                transport=TransportMetadata(
                    protocol="simplexchat",
                    substrate="ip",
                    signature_valid=(
                        None
                        if msg_verified is None
                        else _MSG_VERIFIED_SIGNATURE.get(msg_verified)
                    ),
                ),
                native=NativeMetadata(data={"simplexchat": native}),
            ),
        )

"""Normalize the official API's group/direct chat items without global identities."""

from __future__ import annotations

import re
from collections.abc import Mapping
from datetime import datetime, timezone
from typing import Any
from uuid import NAMESPACE_URL, uuid5

from medre.core.events.canonical import CanonicalEvent, EventRelation, NativeRef
from medre.core.events.metadata import EventMetadata, NativeMetadata, TransportMetadata

from .config import SimplexChatConfig, plain_text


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
        self, info: Mapping[str, Any], item: Mapping[str, Any]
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
        if (
            content.get("type") != "rcvMsgContent"
            or message.get("type") != "text"
            or type(item_id) is not int
            or not 1 <= item_id <= 2**63 - 1
            or meta.get("itemEdited") is not False
            or meta.get("itemDeleted") is not None
            or meta.get("itemLive") is True
            or item.get("file") is not None
        ):
            return None
        text = message.get("text")
        if (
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
        try:
            timestamp = datetime.fromisoformat(meta["itemTs"].replace("Z", "+00:00"))
            if timestamp.tzinfo is None:
                return None
            timestamp = timestamp.astimezone(timezone.utc)
        except (KeyError, TypeError, ValueError, AttributeError, OverflowError):
            return None
        reference = self.reference(channel, item_id)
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
        return CanonicalEvent(
            event_id=str(
                uuid5(NAMESPACE_URL, f"medre:{self.config.adapter_id}:{reference}")
            ),
            event_kind="message.created",
            schema_version=1,
            timestamp=timestamp,
            source_adapter=self.config.adapter_id,
            source_transport_id=sender,
            source_channel_id=channel,
            parent_event_id=None,
            lineage=(),
            relations=relations,
            payload={"body": text},
            source_native_ref=NativeRef(self.config.adapter_id, channel, reference),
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

"""SDK-free source and destination using the provider's codec and validation."""

from dataclasses import replace
from datetime import datetime, timezone
from uuid import uuid4

import msgspec
from medre.core.contracts.adapter import (
    AdapterContext,
    AdapterHandoffResult,
    AdapterInfo,
    AdapterPermanentError,
    AdapterSendError,
)
from medre.core.events.attachments import attachment_descriptor_from_event_payload
from medre.core.events.canonical import CanonicalEvent
from medre.core.rendering.renderer import RenderingResult
from medre.core.supervision.diagnostic_contract import COMMON_DIAGNOSTIC_KEYS

from .adapter import SimplexChatAdapter, validate_payload
from .codec import SimplexChatCodec
from .config import SimplexChatConfig, conversation


class FakeSimplexChatAdapter(SimplexChatAdapter):
    def __init__(
        self,
        adapter_id: str,
        config: SimplexChatConfig | None = None,
        chat_allowlist: tuple[str, ...] | None = None,
    ) -> None:
        """Mirror the real adapter, scoped to an explicit destination set.

        Core's fake-factory destination binding inspects factory
        signatures for ``*_allowlist`` keywords and passes the
        route-declared destinations, so the fake admits the channels the
        configuration addresses to it while its gate still refuses
        undeclared ones. Without the keyword the default ``group:1``
        scope holds; when both are given the allowlist wins over the
        config's own chats.
        """
        if chat_allowlist is not None:
            config = (
                replace(config, chats=chat_allowlist)
                if config is not None
                else SimplexChatConfig(adapter_id, chats=chat_allowlist)
            )
        super().__init__(config or SimplexChatConfig(adapter_id, chats=("group:1",)))
        self.delivered_payloads: list[RenderingResult] = []
        self.delivered_attachments: list[dict[str, object]] = []

    async def start(self, ctx: AdapterContext) -> None:
        self.ctx = ctx
        self._mark_started(ctx)
        self.state = "healthy"

    async def stop(self, timeout: float = 5.0) -> None:
        self.state = "unknown"

    async def deliver(self, result: RenderingResult) -> AdapterHandoffResult:
        validate_payload(result, self.config)
        if self.state != "healthy":
            raise AdapterSendError("SimpleX fake is not started")
        self.delivered_payloads.append(result)
        del self.delivered_payloads[:-1000]
        if "attachment" in result.payload:
            # SDK-free parity for the media contract: the retained
            # descriptor is what the offline fake can record — bytes and
            # native uploads stay live-tier behavior.
            descriptor = attachment_descriptor_from_event_payload(result.payload)
            if descriptor is None or not descriptor.retained:
                raise AdapterPermanentError(
                    "attachment_unavailable:"
                    + (descriptor.unavailable_reason if descriptor else "not_retained")
                )
            self.delivered_attachments.append(descriptor.to_payload())
            del self.delivered_attachments[:-1000]
        return AdapterHandoffResult(
            native_message_id=f"fake-simplexchat:{uuid4().hex}",
            native_channel_id=result.target_channel,
            note="SDK-free fake; no native receipt",
        )

    async def health_check(self) -> AdapterInfo:
        return AdapterInfo(
            self.adapter_id,
            self.platform,
            self.role,
            "0.4.0",
            self._capabilities,
            health=self.state,
        )

    def diagnostics(self) -> dict[str, object]:
        """Expose retained health and explicit unknowns without native I/O."""
        return {
            **dict.fromkeys(sorted(COMMON_DIAGNOSTIC_KEYS)),
            "health": self.state,
            "mode": "fake",
            "fake": True,
            "delivered": len(self.delivered_payloads),
        }

    def make_event(
        self,
        *,
        text: str,
        event_kind: str = "message.created",
        channel: str | None = None,
    ) -> CanonicalEvent:
        if event_kind not in {"message.created", "message.text"}:
            raise ValueError("SimpleX fake supports text messages")
        channel = channel or self.config.chats[0]
        kind, number = conversation(channel)
        config = replace(self.config, chats=tuple(set(self.config.chats) | {channel}))
        info = (
            {"type": kind, "groupInfo": {"groupId": number}}
            if kind == "group"
            else {
                "type": kind,
                "contact": {"contactId": number, "localDisplayName": "Alice"},
            }
        )
        direction = (
            {
                "type": "groupRcv",
                "groupMember": {
                    "groupMemberId": 2,
                    "localDisplayName": "Alice",
                    "blockedByAdmin": False,
                },
            }
            if kind == "group"
            else {"type": "directRcv"}
        )
        item = {
            "chatDir": direction,
            "meta": {
                "itemId": uuid4().int % 2**62 + 1,
                "itemTs": datetime.now(timezone.utc).isoformat(),
                "itemEdited": False,
            },
            "content": {
                "type": "rcvMsgContent",
                "msgContent": {"type": "text", "text": text},
            },
        }
        event = SimplexChatCodec(config, "fake-profile").decode(info, item)
        if event is None:
            raise ValueError("Invalid SimpleX fake message")
        return msgspec.structs.replace(event, event_kind=event_kind)

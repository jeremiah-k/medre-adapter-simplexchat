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
from medre.core.ingress.content import AttachmentContentUnavailableError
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
        if "attachment" in result.payload:
            # SDK-free parity for the media contract: the offline lane
            # drives the same seam staging as the real delivery leg — the
            # shared loader acquires one transfer permit and loads the
            # retained bytes under the policy deadline — and records the
            # measured facts it observed. Only the native upload stays
            # live-tier behavior; content is never fabricated.
            descriptor = attachment_descriptor_from_event_payload(result.payload)
            if descriptor is None or not descriptor.retained:
                reason = (
                    descriptor.unavailable_reason if descriptor is not None else None
                )
                raise AdapterPermanentError(
                    f"attachment_unavailable:{reason or 'not_retained'}"
                )
            seam = self.ctx.attachments if self.ctx is not None else None
            if seam is None or not seam.policy.enabled:
                raise AdapterPermanentError("attachment_unavailable:policy_disabled")
            content_ref = descriptor.content_ref
            assert content_ref is not None
            try:
                stored = await self._load_attachment(seam, result.event_id, content_ref)
            except AttachmentContentUnavailableError as exc:
                raise AdapterPermanentError(
                    f"attachment_unavailable:{exc.reason}"
                ) from None
            except TimeoutError:
                # Covers the transfer deadline and the permit acquisition
                # wait (its expiry subclasses TimeoutError).
                raise AdapterSendError(
                    "attachment transfer timed out", transient=True
                ) from None
            record = descriptor.to_payload()
            record["size_bytes"] = stored.size_bytes
            self.delivered_attachments.append(record)
            del self.delivered_attachments[:-1000]
        # Delivery records only what preparation produced: a policy or
        # content failure above raises before this point, so a failed or
        # retried handoff never inflates the delivered diagnostics.
        self.delivered_payloads.append(result)
        del self.delivered_payloads[:-1000]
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

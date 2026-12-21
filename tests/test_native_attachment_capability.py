"""The declared native file-transfer capability and its routing consequences.

SimpleX Chat's native file-transfer surface rides the worker RPC session the
same way text does: invitations arrive inside ``newChatItems``, accepted
transfers complete through ``rcvFileComplete``, and files are sent as part of
the message (``ComposedMessage.fileSource``). The adapter declares the
``attachments`` capability only when both halves of that surface exist.
"""

from medre.core.planning.capability_decision import resolver

from medre.adapters.simplexchat.adapter import CAPABILITIES, SimplexChatAdapter
from medre.adapters.simplexchat.config import SimplexChatConfig
from medre.adapters.simplexchat.fake import FakeSimplexChatAdapter


def test_capabilities_declare_native_attachments():
    assert CAPABILITIES.attachments is True


def test_fake_and_real_capabilities_agree():
    config = SimplexChatConfig("sx", chats=("group:1",))
    real = SimplexChatAdapter(config)._capabilities
    fake = FakeSimplexChatAdapter("sx")._capabilities
    assert real == fake


def test_file_events_route_native_for_the_declared_capability():
    from uuid import uuid4
    from datetime import datetime, timezone

    from medre.core.events.canonical import CanonicalEvent
    from medre.core.events.metadata import EventMetadata

    event = CanonicalEvent(
        event_id=str(uuid4()),
        event_kind="message.file",
        schema_version=1,
        timestamp=datetime.now(timezone.utc),
        source_adapter="sx",
        source_transport_id="peer",
        source_channel_id="group:1",
        parent_event_id=None,
        lineage=(),
        relations=(),
        payload={"body": "", "attachment": {"kind": "file"}},
        source_native_ref=None,
        metadata=EventMetadata(),
    )
    decision = resolver.decide(event, CAPABILITIES, target_adapter="sx")
    assert decision.capability_level == "native"
    assert decision.delivery_strategy == "direct"

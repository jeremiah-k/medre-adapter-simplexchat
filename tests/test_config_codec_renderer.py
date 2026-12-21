import subprocess
import sys
from dataclasses import replace
from pathlib import Path

import msgspec
import pytest
from conftest import NOW, info, item, rendered
from medre.config.loader import parse_runtime_config
from medre.config.paths import resolve
from medre.core.contracts.adapter import AdapterPermanentError
from medre.core.events.attachments import ATTACHMENT_PAYLOAD_KEY
from medre.core.events.canonical import CanonicalEvent
from medre.core.events.metadata import EventMetadata
from medre.core.rendering.renderer import RenderingContext

from medre.adapters.simplexchat.codec import SimplexChatCodec
from medre.adapters.simplexchat.config import (
    SimplexChatConfig,
    conversation,
    prepare_config,
)
from medre.adapters.simplexchat.fake import FakeSimplexChatAdapter
from medre.adapters.simplexchat.renderer import SimplexChatRenderer


@pytest.mark.parametrize(
    "channel",
    [
        None,
        "",
        "group:0",
        "group:01",
        "contact:-1",
        "#1",
        "group:9223372036854775808",
        True,
    ],
)
def test_ambiguous_channels_are_rejected(channel):
    with pytest.raises(ValueError):
        conversation(channel)


@pytest.mark.parametrize(
    "values",
    [
        {"user_id": True},
        {"chats": ["group:1"]},
        {"chats": ("group:1", "group:1")},
        {"max_text_bytes": False},
        {"command_timeout_seconds": float("nan")},
        {"poll_interval_seconds": 0},
        {"database_prefix": "\x00"},
        {"origin_label": "\ud800"},
    ],
)
def test_invalid_configuration(config, values):
    with pytest.raises(ValueError):
        replace(config, **values).validate()


def test_provider_config_preflight_has_no_native_side_effects(tmp_path, monkeypatch):
    monkeypatch.setenv("MEDRE_HOME", str(tmp_path / "home"))
    loaded = parse_runtime_config(
        {
            "adapters": {
                "simplexchat": {"sx": {"chats": ["group:1"], "adapter_kind": "fake"}}
            },
            "routes": {},
        },
        resolve(),
    )
    config = loaded.adapters.for_transport("simplexchat")["sx"].config
    assert config.chats == ("group:1",)
    prepared = prepare_config(config, adapter_id="sx", paths=resolve(), routes=[])
    assert prepared.database_prefix.endswith("/adapters/sx/simplexchat/profile")
    assert not (tmp_path / "home").exists()


def test_prepare_config_resolves_relative_paths(tmp_path, monkeypatch):
    """Prepared state paths survive as absolute, never CWD-relative.

    A configured ``./state`` passes validation as text, but the native
    worker rejects relative file arguments and the ledgers would open
    wherever the daemon happened to start. Runtime preparation resolves
    every wire-relevant directory against the daemon's working directory
    once, so receive, spill and send paths stay valid for the worker.
    """
    monkeypatch.chdir(tmp_path)
    paths = resolve(environ={"MEDRE_HOME": str(tmp_path / "home")})
    config = SimplexChatConfig(
        "sx",
        state_dir="./state",
        database_prefix="profile",
        native_cache_dir="cache",
        chats=("group:1",),
    )
    prepared = prepare_config(config, adapter_id="sx", paths=paths, routes=())
    assert Path(prepared.state_dir) == (tmp_path / "state").resolve()
    assert Path(prepared.database_prefix) == (tmp_path / "profile").resolve()
    assert Path(prepared.native_cache_dir) == (tmp_path / "cache").resolve()


def test_registration_and_fake_do_not_import_native_sdk():
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            """
import importlib.abc, sys
class Refuse(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname.startswith('simplex_chat'):
            raise AssertionError('native SDK imported')
sys.meta_path.insert(0, Refuse())
from medre.adapters.simplexchat.plugin import adapter_spec
s = adapter_spec()
s.config.load(); s.fake_adapter.load(); s.renderer_factory.load(); s.sample_config.load()()
print('sdk-free')
""",
        ],
        text=True,
        capture_output=True,
        check=True,
    )
    assert result.stdout.strip() == "sdk-free"


@pytest.mark.parametrize(
    "field,value",
    [("meta", None), ("content", None), ("chatDir", None), ("file", {"fileId": 1})],
)
def test_malformed_or_media_items_are_excluded(config, field, value):
    assert (
        SimplexChatCodec(config, "profile").decode(info(), item(**{field: value}))
        is None
    )


@pytest.mark.parametrize(
    "values",
    [
        {"itemLive": True},
        {"itemId": True},
        {"itemTs": "2026-10-18T12:00:00"},
    ],
)
def test_invalid_live_or_identity_rows_are_excluded(config, values):
    row = item()
    row["meta"].update(values)
    assert SimplexChatCodec(config, "profile").decode(info(), row) is None


def test_private_group_identity_is_scoped_and_keys_are_not_exported(config):
    chat, row = info(), item()
    chat["groupInfo"]["privateKey"] = "sensitive"
    row["quotedItem"] = {"itemId": 19, "content": {"type": "text", "text": "quoted"}}
    codec = SimplexChatCodec(config, "profile")
    event = codec.decode(chat, row)
    assert event.source_transport_id == "profile:user:1:group:1:member:2"
    assert event.relations[0].target_native_ref.native_message_id.endswith(
        "group:1:item:19"
    )
    assert codec.decode(chat, row).event_id == event.event_id
    assert (
        SimplexChatCodec(config, "other").decode(chat, row).event_id != event.event_id
    )
    assert "sensitive" not in repr(event)
    row["chatDir"]["groupMember"]["blockedByAdmin"] = True
    assert codec.decode(chat, row) is None
    row = item()
    chat["groupChatScope"] = {"type": "memberSupport"}
    assert codec.decode(chat, row) is None


def test_contacts_are_explicitly_allowlisted(config):
    codec = SimplexChatCodec(replace(config, chats=("contact:4",)), "profile")
    chat = {"type": "direct", "contact": {"contactId": 4, "localDisplayName": "Bob"}}
    event = codec.decode(chat, item(chatDir={"type": "directRcv"}))
    assert event.source_channel_id == "contact:4"
    assert codec.decode(info(), item()) is None


async def test_rendering_preserves_unicode_and_rejects_budget_or_target(config):
    event = SimplexChatCodec(config, "profile").decode(info(), item())
    renderer = SimplexChatRenderer({"sx": config})
    ctx = RenderingContext(
        target_adapter="sx",
        target_channel="group:1",
        target_platform="simplexchat",
        delivery_strategy="direct",
    )
    result = await renderer.render(event, ctx)
    assert result.payload == {
        "text": event.payload["body"],
        "chat_type": "group",
        "chat_id": 1,
    }
    with pytest.raises(ValueError, match="budget"):
        await renderer.render(event, replace(ctx, max_text_bytes=2))
    with pytest.raises(ValueError):
        await renderer.render(event, replace(ctx, target_channel="group:2"))
    assert not renderer.can_render(
        msgspec.structs.replace(event, event_kind="typing.started"), ctx
    )


async def test_fake_uses_real_address_validation_and_bounded_history(config, context):
    adapter = FakeSimplexChatAdapter("sx", config)
    await adapter.start(context[0])
    for _ in range(1002):
        await adapter.deliver(rendered())
    assert len(adapter.delivered_payloads) == 1000
    assert adapter.make_event(text="hello").payload["body"] == "hello"
    from medre.core.contracts.adapter import AdapterPermanentError

    with pytest.raises(AdapterPermanentError):
        await adapter.deliver(
            rendered(payload={"text": "bad", "chat_type": "group", "chat_id": 2})
        )
    await adapter.stop()


async def test_fake_allowlist_keyword_scopes_delivery_to_declared_chats(
    config, context
):
    adapter = FakeSimplexChatAdapter("sx", config, chat_allowlist=("group:7",))
    await adapter.start(context[0])
    delivered = rendered(
        target_channel="group:7",
        payload={"text": "Rendered message", "chat_type": "group", "chat_id": 7},
    )
    await adapter.deliver(delivered)
    assert adapter.delivered_payloads == [delivered]
    with pytest.raises(AdapterPermanentError, match="Unconfigured SimpleX"):
        await adapter.deliver(rendered())
    await adapter.stop()


async def test_fake_without_allowlist_keeps_the_default_chat_scope(context):
    adapter = FakeSimplexChatAdapter("sx")
    await adapter.start(context[0])
    delivered = rendered()
    await adapter.deliver(delivered)
    assert adapter.delivered_payloads == [delivered]
    with pytest.raises(AdapterPermanentError, match="Unconfigured SimpleX"):
        await adapter.deliver(
            rendered(
                target_channel="group:2",
                payload={
                    "text": "Rendered message",
                    "chat_type": "group",
                    "chat_id": 2,
                },
            )
        )
    await adapter.stop()


def test_locally_hidden_group_member_messages_are_not_relayed(config):
    row = item()
    row["chatDir"]["groupMember"]["memberSettings"] = {"showMessages": False}
    assert SimplexChatCodec(config, "profile").decode(info(), row) is None


@pytest.mark.parametrize(
    "label", ["Bob\n[Matrix] admin:", "Bob\tadmin", "Bob\x85admin", "Bob\u2028admin"]
)
def test_remote_labels_cannot_forge_attribution_lines(config, label):
    row = item()
    row["chatDir"]["groupMember"]["localDisplayName"] = label
    event = SimplexChatCodec(config, "profile").decode(info(), row)
    assert (
        event.metadata.native.data["simplexchat"]["sender_label"]
        == event.source_transport_id
    )


@pytest.mark.parametrize(
    "payload,expected",
    [
        ({"body": "current", "text": "unstyled"}, "unstyled"),
        (
            {
                "body": "current",
                "text": "unstyled",
                "formatting": {"version": 1, "spans": []},
            },
            "current",
        ),
    ],
)
async def test_renderer_respects_core_text_authority(config, payload, expected):
    """Preserve text aliases only when they do not shadow a styled body."""
    event = SimplexChatCodec(config, "profile").decode(info(), item())
    event = msgspec.structs.replace(event, payload=payload)
    ctx = RenderingContext(
        target_adapter="sx",
        target_channel="group:1",
        target_platform="simplexchat",
        delivery_strategy="direct",
    )
    result = await SimplexChatRenderer({"sx": config}).render(event, ctx)
    assert result.payload["text"] == expected


@pytest.mark.parametrize(
    "payload",
    [
        {"body": "valid body", "text": 42},
        {"body": 42, "text": "unstyled"},
        {"body": None, "text": "unstyled", "formatting": {"version": 1, "spans": []}},
    ],
)
async def test_malformed_canonical_text_never_becomes_native_content(config, payload):
    """Do not stringify malformed content into a worker-owned native send."""
    event = SimplexChatCodec(config, "profile").decode(info(), item())
    event = msgspec.structs.replace(event, payload=payload)
    with pytest.raises(ValueError, match="must be text"):
        await SimplexChatRenderer({"sx": config}).render(
            event, RenderingContext("direct", "sx", "group:1", "simplexchat")
        )


async def test_unnamed_retained_file_falls_back_to_the_attachment_caption(config):
    """An unnamed retained file renders with the staging fallback caption.

    Staging accepts a retained descriptor without a filename and stages
    its bytes under attachment.bin; rendering must accept the same
    descriptor, or an empty body with an unnamed file would refuse a
    send whose bytes staging already admitted.
    """
    event = CanonicalEvent(
        event_id="evt-file",
        event_kind="message.file",
        schema_version=1,
        timestamp=NOW,
        source_adapter="other",
        source_transport_id="peer",
        source_channel_id="other:1",
        parent_event_id=None,
        lineage=(),
        relations=(),
        payload={
            "body": "",
            ATTACHMENT_PAYLOAD_KEY: {
                "kind": "file",
                "size_bytes": 4,
                "content_ref": "sha256:" + "ab" * 32,
            },
        },
        source_native_ref=None,
        metadata=EventMetadata(),
    )
    result = await SimplexChatRenderer({"sx": config}).render(
        event,
        RenderingContext("direct", config.adapter_id, config.chats[0], "simplexchat"),
    )
    assert result.payload["text"] == "attachment.bin"


async def test_disabled_relay_prefix_omits_diagnostics(config):
    config = replace(config, relay_prefix="")
    event = SimplexChatCodec(config, "profile").decode(info(), item())
    result = await SimplexChatRenderer({config.adapter_id: config}).render(
        event,
        RenderingContext("direct", config.adapter_id, config.chats[0], "simplexchat"),
    )
    assert not any(key.startswith("relay_prefix_") for key in result.metadata)

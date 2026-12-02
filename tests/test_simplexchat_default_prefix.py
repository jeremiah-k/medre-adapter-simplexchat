"""Default visible attribution tags the origin and names the full sender."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

import pytest
from medre.core.events import CanonicalEvent, EventMetadata, NativeMetadata
from medre.core.rendering.renderer import RenderingContext

from medre.adapters.simplexchat.config import SimplexChatConfig
from medre.adapters.simplexchat.renderer import SimplexChatRenderer

CHAT = "group:1"


def message(native: dict[str, object] | None = None) -> CanonicalEvent:
    metadata = (
        EventMetadata(native=NativeMetadata(data=native)) if native else EventMetadata()
    )
    return CanonicalEvent(
        event_id="default-prefix-proof",
        event_kind="message.created",
        schema_version=1,
        timestamp=datetime.now(timezone.utc),
        source_adapter="source",
        source_transport_id="@sam:example.org",
        source_channel_id="!room:example.org",
        parent_event_id=None,
        lineage=(),
        relations=(),
        payload={"text": "Testing from medre"},
        metadata=metadata,
    )


def project(**fields: Any):
    def _project(*a: Any, **kw: Any) -> dict[str, str | None]:
        return {"source_sender_label": "River", **fields}

    return _project


@pytest.fixture
def renderer(monkeypatch):
    monkeypatch.setattr(
        "medre.adapters.simplexchat.renderer.project_source_fields",
        project(source_platform="matrix"),
    )
    return SimplexChatRenderer({"sx": SimplexChatConfig("sx", chats=(CHAT,))})


def render_context(**overrides):
    return RenderingContext(
        target_adapter="sx",
        target_platform="simplexchat",
        target_channel=CHAT,
        delivery_strategy="direct",
        **overrides,
    )


async def test_matrix_source_renders_origin_code_with_label(renderer):
    result = await renderer.render(
        message(), render_context(source_origin_label="MatrixRoom")
    )
    assert result.payload["text"] == "[MA] River/MatrixRoom: Testing from medre"
    assert result.metadata["relay_prefix_template"] == "[MA] {sender}/{origin_label}: "


async def test_matrix_source_without_label_omits_the_label_segment(renderer):
    result = await renderer.render(message(), render_context())
    assert result.payload["text"] == "[MA] River: Testing from medre"
    assert result.metadata["relay_prefix_template"] == "[MA] {sender}: "


async def test_simplex_source_renders_untagged_on_its_own_transport(
    renderer, monkeypatch
):
    monkeypatch.setattr(
        "medre.adapters.simplexchat.renderer.project_source_fields",
        project(source_platform="simplexchat"),
    )
    result = await renderer.render(
        message(), render_context(source_origin_label="AptMesh")
    )
    assert result.payload["text"] == "River: Testing from medre"


async def test_unknown_origin_renders_the_bare_sender(renderer, monkeypatch):
    monkeypatch.setattr(
        "medre.adapters.simplexchat.renderer.project_source_fields",
        project(source_platform=None),
    )
    result = await renderer.render(
        message(), render_context(source_origin_label="AptMesh")
    )
    assert result.payload["text"] == "River: Testing from medre"


async def test_empty_prefix_disables_attribution(renderer):
    from dataclasses import replace

    config = replace(renderer.configs["sx"], relay_prefix="")
    result = await SimplexChatRenderer({"sx": config}).render(
        message(), render_context(source_origin_label="MatrixRoom")
    )
    assert result.payload["text"] == "Testing from medre"
    assert not any(key.startswith("relay_prefix_") for key in result.metadata)


async def test_unusable_sender_leaves_no_prefix_metadata(renderer, monkeypatch):
    from medre.core.rendering.attribution import RelayAttribution

    monkeypatch.setattr(
        "medre.adapters.simplexchat.renderer.resolve_relay_attribution",
        lambda *args, **kwargs: RelayAttribution(
            source_platform="matrix",
            source_sender_label="\x07",
            source_sender_short_label="   ",
        ),
    )
    result = await renderer.render(message(), render_context())
    assert result.payload["text"] == "Testing from medre"
    assert not any(key.startswith("relay_prefix_") for key in result.metadata)

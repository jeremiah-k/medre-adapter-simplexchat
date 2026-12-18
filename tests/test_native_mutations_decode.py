"""Source-side decode of SimpleX native edit/delete events at the 7.1.3 pin.

Row shapes in this file mirror the pinned SDK's generated types
(``simplex_chat.types``): ``chatItemUpdated`` carries one full ``AChatItem``
whose ``CIMeta`` sets ``itemEdited`` (the volatile ``updatedAt`` stamp is not
part of the edit's identity — admission keys on the item's native
``chat_item_versions`` id, which only real edits append to);
``chatItemsDeleted`` carries ``ChatItemDeletion`` rows whose
``deletedChatItem`` is the pre-deletion item and whose optional
``toChatItem`` is the post-state row marked deleted in ``CIMeta``
(``itemDeleted``, ``CIDeleted``). Remote deletions arrive with
``byUser=False`` and keep their original received content unless
full-delete moderation rewrote it to ``rcvModerated``; local deletions of
received copies arrive with ``byUser=True`` and stay unforwarded, and
``byUser=False`` hard-deletes carry no ``toChatItem`` at all.
"""

import json
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from uuid import NAMESPACE_URL, uuid5

import pytest
from conftest import deleted_item, edited_item, info, item, version
from jsonschema import Draft202012Validator
from medre.core.events.canonical import NativeRef

from medre.adapters.simplexchat.codec import SimplexChatCodec, _event_timestamp

ORIGINAL_REF = "profile:user:1:group:1:item:20"


def codec(config):
    return SimplexChatCodec(config, "profile")


def test_timestamp_conversion_overflow_stays_guarded():
    """An aware timestamp whose UTC normalization under- or overflows the
    datetime range is rejected, never raised into the live loop."""
    assert _event_timestamp("0001-01-01T00:00:30+01:00") is None
    assert _event_timestamp("9999-12-31T23:30:00-01:00") is None
    # Valid offsets still normalize to UTC inside the guarded block.
    assert _event_timestamp("0001-01-01T00:30:00+00:30") == datetime(
        1, 1, 1, 0, 0, tzinfo=UTC
    )
    assert _event_timestamp("9999-12-31T23:30:00+00:30") == datetime(
        9999, 12, 31, 23, 0, tzinfo=UTC
    )
    naive = _event_timestamp("2026-10-18T01:02:03")
    assert naive is None


def native_schema():
    data = json.loads(Path("docs/schemas/native.schema.json").read_text())
    return Draft202012Validator(data)


def with_meta(row, **values):
    row["meta"].update(values)
    return row


def test_edited_item_decodes_as_scoped_edit_mutation(config):
    event = codec(config).decode(info(), edited_item(), version=version())
    assert event.event_kind == "message.edited"
    assert event.payload == {"body": "Edited body"}
    assert len(event.relations) == 1
    relation = event.relations[0]
    assert relation.relation_type == "edit"
    assert relation.target_event_id is None
    assert relation.target_native_ref == NativeRef("sx", "group:1", ORIGINAL_REF)
    assert relation.fallback_text is None
    assert relation.target_fact is None
    assert relation.metadata == {}
    assert event.source_native_ref == NativeRef(
        "sx", "group:1", f"{ORIGINAL_REF}:edited:v41"
    )
    assert event.timestamp == datetime(2026, 10, 18, 1, 2, 3, tzinfo=UTC)
    assert event.parent_event_id is None
    assert event.lineage == ()


@pytest.mark.parametrize(
    "updates",
    [
        {},
        {"deleted_type": "moderated"},
        # Full-delete moderation rewrites the content to rcvModerated.
        {
            "deleted_type": "moderated",
            "content": {"type": "rcvModerated", "deleteMode": "broadcast"},
        },
    ],
)
def test_deleted_item_decodes_as_scoped_delete_mutation(config, updates):
    event = codec(config).decode(info(), deleted_item(20, **updates))
    assert event.event_kind == "message.deleted"
    assert event.payload == {}
    assert len(event.relations) == 1
    relation = event.relations[0]
    assert relation.relation_type == "delete"
    assert relation.target_event_id is None
    assert relation.target_native_ref == NativeRef("sx", "group:1", ORIGINAL_REF)
    assert relation.fallback_text is None
    assert relation.target_fact is None
    assert event.source_native_ref.native_message_id == f"{ORIGINAL_REF}:deleted"
    assert event.timestamp == datetime(2026, 10, 18, 1, 2, 3, tzinfo=UTC)


def test_mutation_event_ids_are_stable_scoped_and_collision_free(config):
    row = edited_item()
    first = codec(config).decode(info(), row, version=version())
    assert (
        first.event_id == codec(config).decode(info(), row, version=version()).event_id
    )
    assert first.event_id == str(
        uuid5(NAMESPACE_URL, f"medre:sx:{ORIGINAL_REF}:edited:v41")
    )
    later = codec(config).decode(info(), row, version=version(42))
    assert later.event_id != first.event_id
    # A read-bumped updatedAt stamp cannot change the edit's identity.
    bumped = codec(config).decode(
        info(), edited_item(updated_at="2026-10-18T09:09:09Z"), version=version()
    )
    assert bumped.event_id == first.event_id
    assert (
        SimplexChatCodec(config, "other")
        .decode(info(), row, version=version())
        .event_id
        != first.event_id
    )
    created = codec(config).decode(info(), item())
    assert created.event_kind == "message.created"
    assert created.event_id != first.event_id


@pytest.mark.parametrize(
    "row",
    [
        # The edit body is the resolved version row's text, so the same
        # plain-text and byte-budget rules apply to it.
        (edited_item(), version(text="   ")),
        (edited_item(), version(text="x" * 16385)),
        (edited_item(), version(msgContent={"type": "image"})),
        (edited_item(file={"fileId": 3}), version()),
        (with_meta(edited_item(), itemLive=True), version()),
        deleted_item(deleted_type="blocked"),
        deleted_item(deleted_type="blockedByAdmin"),
        with_meta(deleted_item(), itemLive=True),
        deleted_item(file={"fileId": 3}),
        deleted_item(
            content={
                "type": "sndMsgContent",
                "msgContent": {"type": "text", "text": "sent"},
            }
        ),
    ],
)
def test_undecodable_mutation_rows_are_dropped_without_fabrication(config, row):
    if isinstance(row, tuple):
        row, resolved = row
    else:
        resolved = None
    assert codec(config).decode(info(), row, version=resolved) is None


def test_edits_never_decode_without_a_resolved_version_row(config):
    codec_ = codec(config)
    row = edited_item()
    assert codec_.decode(info(), row) is None
    assert codec_.decode(info(), row, version="41") is None
    assert codec_.decode(info(), row, version=version(0)) is None
    assert codec_.decode(info(), row, version=version(-1)) is None
    assert codec_.decode(info(), row, version=version("41")) is None
    assert codec_.decode(info(), row, version=version(2**63)) is None
    assert codec_.decode(info(), row, version=version(itemVersionTs=None)) is None
    assert (
        codec_.decode(info(), row, version=version(msgContent={"type": "image"}))
        is None
    )
    assert codec_.decode(info(), row, version=version(text="   ")) is None
    assert codec_.decode(info(), row, version=version()).payload == {
        "body": "Edited body"
    }


def test_mutation_kinds_classify_rows_for_version_keyed_admission(config):
    codec_ = codec(config)
    assert codec_.mutation_kind(item()["meta"]) is None
    assert codec_.mutation_kind(edited_item()["meta"]) == "edited"
    assert codec_.mutation_kind(deleted_item()["meta"]) == "deleted"
    finalized = edited_item()
    finalized["meta"]["itemDeleted"] = {"type": "deleted"}
    assert codec_.mutation_kind(finalized["meta"]) == "deleted"
    assert codec_.mutation_kind(None) is None


def test_mutations_preserve_sender_scope_and_native_projection(config):
    event = codec(config).decode(info(), edited_item(), version=version())
    assert event.source_transport_id == "profile:user:1:group:1:member:2"
    native = event.metadata.native.data["simplexchat"]
    assert native["schema_version"] == 1
    assert native["profile_id"] == "profile"
    assert native["item_id"] == 20
    assert native["conversation"] == "group:1"
    native_schema().validate(native)
    assert event.metadata.transport.protocol == "simplexchat"
    assert "sensitive" not in repr(event)


def test_mutations_never_carry_reply_relations(config):
    row = edited_item(
        quotedItem={"itemId": 19, "content": {"type": "text", "text": "q"}}
    )
    event = codec(config).decode(info(), row, version=version())
    assert [relation.relation_type for relation in event.relations] == ["edit"]


def test_direct_channel_mutations_stay_scoped_to_the_contact(config):
    scoped = SimplexChatCodec(replace(config, chats=("contact:4",)), "profile")
    chat = {"type": "direct", "contact": {"contactId": 4, "localDisplayName": "Bob"}}
    event = scoped.decode(
        chat, edited_item(chatDir={"type": "directRcv"}), version=version()
    )
    assert event.event_kind == "message.edited"
    assert event.source_transport_id == "profile:user:1:contact:4"
    assert event.relations[0].target_native_ref.native_channel_id == "contact:4"
    assert scoped.decode(info(), edited_item(), version=version()) is None


def test_hidden_or_blocked_members_are_not_decoded_from_mutations(config):
    row = edited_item()
    row["chatDir"]["groupMember"]["memberSettings"] = {"showMessages": False}
    assert codec(config).decode(info(), row, version=version()) is None
    row = edited_item()
    row["chatDir"]["groupMember"]["blockedByAdmin"] = True
    assert codec(config).decode(info(), row, version=version()) is None

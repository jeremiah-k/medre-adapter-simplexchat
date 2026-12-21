"""Decoding completed native file rows into ``message.file`` events.

A completed received file decodes like a created message: same identity,
direction and policy gates, a caption body, a declared attachment
descriptor, and an adapter-owned native ``file`` projection that carries the
locator facts (id, name, declared size, at-rest path and media kind) the
acquisition step needs. Key material never enters the projection.
"""

from conftest import completed_file, file_item, info

from medre.adapters.simplexchat.codec import SimplexChatCodec
from medre.adapters.simplexchat.config import SimplexChatConfig


def codec(**overrides):
    defaults = {"adapter_id": "sx", "chats": ("group:1",)}
    defaults.update(overrides)
    return SimplexChatCodec(SimplexChatConfig(**defaults), "p1")


def run(row, **config):
    return codec(**config).decode(info(), row, version=None, created_replay=False)


def test_completed_file_row_decodes_as_message_file(tmp_path):
    event = run(completed_file(20, path=tmp_path / "rcv" / "20-7"))
    assert event is not None and event.event_kind == "message.file"
    assert event.payload["body"] == ""
    declared = event.payload["attachment"]
    assert declared == {
        "kind": "file",
        "filename": "report.pdf",
        "size_bytes": 64,
    }
    assert "content_ref" not in declared and "unavailable_reason" not in declared


def test_file_event_keeps_created_identity_and_projection(tmp_path):
    row = completed_file(20, path=tmp_path / "rcv" / "20-7")
    event = run(row)
    assert event.source_native_ref.native_message_id == "p1:user:1:group:1:item:20"
    # Two independent decodes of the same row agree on the event id — a
    # decoder that minted a fresh id per decode would fail this — and a
    # different native item yields a different one.
    assert run(row).event_id == event.event_id
    assert run(completed_file(21, path=tmp_path / "rcv" / "21-8")).event_id != (
        event.event_id
    )
    native = event.metadata.native.data["simplexchat"]
    projection = native["file"]
    assert projection == {
        "kind": "file",
        "file_id": 7,
        "file_name": "report.pdf",
        "file_size": 64,
        "file_path": str(tmp_path / "rcv" / "20-7"),
    }


def test_caption_carries_the_message_body(tmp_path):
    event = run(completed_file(21, path=tmp_path / "f", text="Quarterly numbers"))
    assert event.payload["body"] == "Quarterly numbers"


def test_media_content_types_map_to_descriptor_kinds(tmp_path):
    base = tmp_path / "f"
    image = run(completed_file(30, path=base, content_type="image"))
    assert image.payload["attachment"]["kind"] == "image"
    video = run(completed_file(31, path=base, content_type="video"))
    assert video.payload["attachment"]["kind"] == "video"
    voice = run(completed_file(32, path=base, content_type="voice"))
    assert voice.payload["attachment"]["kind"] == "audio"


def test_invitation_and_mid_transfer_rows_do_not_decode(tmp_path):
    assert run(file_item(33)) is None
    assert run(file_item(34, status="rcvTransfer")) is None
    row = file_item(35, status="rcvError")
    assert run(row) is None


def test_deleted_and_edited_shapes_stay_excluded_for_file_rows(tmp_path):
    deleted = completed_file(36, path=tmp_path / "f")
    deleted["meta"]["itemDeleted"] = {
        "type": "deleted",
        "deletedTs": "2026-10-18T01:02:03Z",
    }
    assert run(deleted) is None


def test_off_channel_and_outbound_file_rows_do_not_decode(tmp_path):
    assert run(completed_file(37, path=tmp_path / "f"), chats=("group:2",)) is None
    sent = completed_file(38, path=tmp_path / "f")
    sent["chatDir"] = {"type": "groupSnd"}
    sent["content"] = {
        "type": "sndMsgContent",
        "msgContent": {"type": "file", "text": ""},
    }
    assert run(sent) is None


def test_malformed_file_fields_do_not_decode(tmp_path):
    no_id = completed_file(39, path=tmp_path / "f")
    no_id["file"]["fileId"] = "7"
    assert run(no_id) is None
    no_name = completed_file(40, path=tmp_path / "f")
    del no_name["file"]["fileName"]
    assert run(no_name) is None
    no_size = completed_file(41, path=tmp_path / "f")
    no_size["file"]["fileSize"] = "64"
    assert run(no_size) is None
    no_path = completed_file(42, path=tmp_path / "f")
    del no_path["file"]["fileSource"]
    assert run(no_path) is None
    bad_text = completed_file(43, path=tmp_path / "f", text="bad\x00caption")
    assert run(bad_text) is None
    shapeless = completed_file(47, path=tmp_path / "f")
    shapeless["file"] = []
    # A carrier whose file field is not an object is rejected before the
    # completion check instead of raising on its status and source reads.
    assert run(shapeless) is None


def test_caption_exceeding_the_text_budget_still_decodes(tmp_path):
    event = run(completed_file(44, path=tmp_path / "f", text="x" * 40_000))
    assert event is not None and event.payload["attachment"]["size_bytes"] == 64


def test_quoted_file_row_keeps_the_reply_relation(tmp_path):
    row = completed_file(45, path=tmp_path / "f")
    row["quotedItem"] = {"itemId": 9, "content": {"text": "earlier"}}
    event = run(row)
    assert event is not None
    (reply,) = event.relations
    assert reply.relation_type == "reply"
    assert reply.target_native_ref.native_message_id == "p1:user:1:group:1:item:9"

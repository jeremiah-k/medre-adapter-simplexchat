"""Isolated checks of the live campaign boundaries without a native server."""

from __future__ import annotations

import asyncio
import hashlib
import importlib.util
import json
import subprocess
from pathlib import Path
from types import SimpleNamespace

import pytest

PATH = Path(__file__).resolve().parents[1] / "scripts/qualify_two_profile_recipient.py"
spec = importlib.util.spec_from_file_location("simplex_campaign_helpers", PATH)
assert spec is not None and spec.loader is not None
gate = importlib.util.module_from_spec(spec)
spec.loader.exec_module(gate)


def test_local_server_requires_numeric_loopback():
    for host in ("127.0.0.1", "[::1]"):
        gate._validate_local_server(f"smp://fingerprint=@{host}:5223")
    for address in (
        "smp://fingerprint=@example.com",
        "smp://fingerprint=@192.0.2.7",
        "smp://fingerprint=@127.0.0.1.evil.test",
        "smp://fingerprint=@localhost",
        "https://127.0.0.1/short-link",
        "smp://fingerprint=@127.0.0.1/other-path",
    ):
        with pytest.raises(ValueError, match="loopback"):
            gate._validate_local_server(address)


def test_xftp_server_requires_numeric_loopback():
    for host in ("127.0.0.1", "[::1]"):
        gate._validate_local_xftp_server(f"xftp://fingerprint=@{host}:15225")
    for address in (
        "xftp://fingerprint=@example.com",
        "xftp://fingerprint=@192.0.2.7",
        "xftp://fingerprint=@127.0.0.1.evil.test",
        "xftp://fingerprint=@localhost",
        "https://127.0.0.1/short-link",
        "xftp://fingerprint=@127.0.0.1/other-path",
    ):
        with pytest.raises(ValueError, match="loopback"):
            gate._validate_local_xftp_server(address)


def test_harness_requires_a_native_full_link_not_https():
    assert gate._full_link(
        {"connLinkContact": {"connFullLink": "simplex:/contact#native"}}
    ).startswith("simplex:/")
    with pytest.raises(RuntimeError, match="full group link"):
        gate._full_link(
            {"connLinkContact": {"connFullLink": "https://example.test/hosted"}}
        )


def test_sender_identity_is_mapped_to_recipient_local_group_ids():
    def group(number, member):
        return {
            "groupId": number,
            "membership": {"memberId": member},
        }

    received = [group(6, "recipient-target"), group(8, "recipient-sibling")]
    sender = {
        "group:6": gate._sha256("sender-target"),
        "group:8": gate._sha256("sender-sibling"),
    }
    rosters = gate._roster(received, sender)
    assert rosters["group:6"] == sorted(
        [gate._sha256("recipient-target"), sender["group:6"]]
    )
    assert rosters["group:8"] == sorted(
        [gate._sha256("recipient-sibling"), sender["group:8"]]
    )


def test_history_rows_normalize_to_the_event_item_shape():
    info = {"type": "group", "groupInfo": {"groupId": 8}}
    item = {
        "chatDir": {"type": "groupRcv", "groupMember": {"memberId": "member-x"}},
        "content": {
            "type": "rcvMsgContent",
            "msgContent": {"type": "text", "text": "retained body"},
        },
        "meta": {"itemId": 21},
        "file": None,
    }
    retained = gate._history_items({"chatInfo": info, "chatItems": [item, "junk"]})
    assert len(retained) == 1
    view = gate._native_view(retained[0])
    assert view is not None
    assert view["channel"] == "group:8"
    assert view["item_id"] == 21
    already_wrapped = gate._history_items(
        {"chatInfo": info, "chatItems": [{"chatInfo": info, "chatItem": item}]}
    )
    assert gate._native_view(already_wrapped[0])["item_id"] == 21
    assert gate._history_items(None) == []
    assert gate._history_items({"chatItems": None}) == []
    assert gate._history_items({"chatItems": "unexpected"}) == []


def test_checkpoint_concurrent_commits_preserve_both_streams(tmp_path):
    context = object.__new__(gate.DurableHarnessContext)
    context.checkpoints_path = tmp_path / "checkpoints.json"
    context._checkpoint_lock = asyncio.Lock()

    async def run():
        await asyncio.gather(
            context._commit("group:5", "cursor-5", "{}"),
            context._commit("group:7", "cursor-7", "{}"),
        )

    asyncio.run(run())
    saved = json.loads(context.checkpoints_path.read_text())
    assert saved == {
        "group:5": {"cursor": "cursor-5", "metadata_json": "{}"},
        "group:7": {"cursor": "cursor-7", "metadata_json": "{}"},
    }
    assert not (tmp_path / "checkpoints.json.tmp").exists()


def test_source_pin_checks_actual_worktree_and_untracked_importable_files(tmp_path):
    repo = tmp_path / "checkout"
    repo.mkdir()
    (repo / "src").mkdir()
    tracked = repo / "src" / "mod.py"
    tracked.write_text("VALUE = 1\n")
    subprocess.run(["git", "init", "-q", str(repo)], check=True)
    subprocess.run(["git", "-C", str(repo), "add", "src/mod.py"], check=True)
    subprocess.run(
        [
            "git",
            "-C",
            str(repo),
            "-c",
            "user.name=Test",
            "-c",
            "user.email=test@example.invalid",
            "commit",
            "-qm",
            "Initial",
        ],
        check=True,
    )
    head = subprocess.check_output(
        ["git", "-C", str(repo), "rev-parse", "HEAD"], text=True
    ).strip()
    assert asyncio.run(gate._source_unchanged(repo, head, "src"))
    tracked.write_text("VALUE = 2\n")
    assert not asyncio.run(gate._source_unchanged(repo, head, "src"))
    tracked.write_text("VALUE = 1\n")
    (repo / "src" / "untracked.py").write_text("VALUE = 3\n")
    assert not asyncio.run(gate._source_unchanged(repo, head, "src"))


def test_redrive_counter_sees_native_request_even_if_result_reused():
    class Session:
        async def call(self, operation: str, **kwargs):
            return None

    class Adapter:
        session = Session()

        async def deliver(self, rendering):
            await self.session.call("send", text="unobserved")
            return "reused"

    adapter = Adapter()
    result, sends = asyncio.run(gate._redrive_with_send_count(adapter, object()))
    assert result == "reused" and sends == 1
    assert adapter.session.call.__func__ is Session.call


def test_fresh_retained_history_requires_exact_item_and_quote(monkeypatch):
    reply = {"item_id": 44, "text_sha256": "4" * 64}
    parent = {"item_id": 21, "text_sha256": "1" * 64}
    actual = {
        "channel": "group:6",
        "item_id": 44,
        "text_sha256": "4" * 64,
        "quoted_item_id": 21,
        "quoted_text_sha256": "1" * 64,
    }
    monkeypatch.setattr(gate, "_native_view", lambda raw: raw)
    assert gate._fresh_reply_retained(
        [actual], channel="group:6", reply=reply, parent=parent
    )
    for key, value in (
        ("channel", "group:8"),
        ("item_id", 45),
        ("quoted_item_id", 30),
        ("quoted_text_sha256", "f" * 64),
    ):
        mutated = {**actual, key: value}
        assert not gate._fresh_reply_retained(
            [mutated], channel="group:6", reply=reply, parent=parent
        )


def _attachment_seam(store):
    from medre.core.ingress.content import (
        AttachmentPolicyState,
        AttachmentRuntimeSeam,
        AttachmentTransferPermits,
    )

    return AttachmentRuntimeSeam(
        policy=AttachmentPolicyState(
            enabled=True,
            max_attachment_bytes=1024,
            transfer_timeout_seconds=5.0,
        ),
        permits=AttachmentTransferPermits(
            max_concurrent=1, acquire_timeout_seconds=1.0
        ),
        content=store,
    )


def test_harness_context_carries_the_attachment_seam(tmp_path):
    seam = _attachment_seam(gate.HarnessAttachmentStore(1024))
    context = gate.DurableHarnessContext("qualifytwo", tmp_path, attachments=seam)
    assert context.context.attachments is seam
    assert context.context.attachments.policy.enabled is True
    assert context.context.attachments.policy.max_attachment_bytes == 1024
    bare = gate.DurableHarnessContext("qualifytwo", tmp_path)
    assert bare.context.attachments is None


def test_harness_content_store_round_trips_verified_bytes(tmp_path):
    from medre.core.ingress.content import AttachmentContentUnavailableError

    store = gate.HarnessAttachmentStore(64)
    data = b"attachment-payload-bytes"
    reference = store.retain("event-1", data)
    assert reference == f"sha256:{hashlib.sha256(data).hexdigest()}"
    stored = asyncio.run(store.load_for_event("event-1", reference))
    assert stored.data == data
    assert stored.size_bytes == len(data)
    with pytest.raises(AttachmentContentUnavailableError) as missing_association:
        asyncio.run(store.load_for_event("event-2", reference))
    assert missing_association.value.reason == "association_missing"
    with pytest.raises(AttachmentContentUnavailableError) as wrong_reference:
        asyncio.run(store.load_for_event("event-1", f"sha256:{'0' * 64}"))
    assert wrong_reference.value.reason == "association_missing"
    store._blobs[reference] = b"tampered"
    with pytest.raises(AttachmentContentUnavailableError) as corrupt:
        asyncio.run(store.load_for_event("event-1", reference))
    assert corrupt.value.reason == "integrity_failed"
    with pytest.raises(ValueError, match="budget"):
        store.retain("event-3", b"x" * 65)
    with pytest.raises(ValueError, match="budget"):
        store.retain("event-4", b"")


def test_harness_journal_records_file_bytes_and_descriptor_only(tmp_path):
    from medre.core.ingress.types import InboundAttachmentContent

    context = gate.DurableHarnessContext("qualifytwo", tmp_path)
    file_event = SimpleNamespace(
        event_id="event-f",
        payload={
            "body": "caption",
            "attachment": {"kind": "file", "filename": "f.bin", "size_bytes": 3},
        },
        event_kind="message.file",
        source_channel_id="group:5",
    )
    asyncio.run(
        context._admit(
            file_event,
            "live",
            attachment=InboundAttachmentContent(data=b"abc", declared_size=3),
        )
    )
    refused_event = SimpleNamespace(
        event_id="event-o",
        payload={
            "body": "caption",
            "attachment": {
                "kind": "file",
                "filename": "big.bin",
                "size_bytes": 9,
                "unavailable_reason": "oversized",
            },
        },
        event_kind="message.file",
        source_channel_id="group:5",
    )
    asyncio.run(context._admit(refused_event, "live", attachment=None))
    text_event = SimpleNamespace(
        event_id="event-t",
        payload={"body": "plain text"},
        event_kind="message.created",
        source_channel_id="group:5",
    )
    asyncio.run(context._admit(text_event, "live", attachment=None))
    entries = gate._journal_entries(tmp_path)
    assert [entry["event_id"] for entry in entries] == [
        "event-f",
        "event-o",
        "event-t",
    ]
    received, refusal, text = entries
    assert received["file_sha256"] == hashlib.sha256(b"abc").hexdigest()
    assert received["size_bytes"] == 3
    assert received["event_kind"] == "message.file"
    assert "unavailable_reason" not in received
    assert refusal["unavailable_reason"] == "oversized"
    assert refusal["declared_size"] == 9
    assert "file_sha256" not in refusal
    assert set(text) == {
        "event_id",
        "text_sha256",
        "provenance",
        "channel",
        "event_kind",
        "admitted_ns",
    }


def test_receipt_and_refusal_reduction_is_exact_keyed():
    digest = "a" * 64
    full_receipt = {
        "event_id": "event-rf",
        "text_sha256": digest,
        "provenance": "live",
        "channel": "group:6",
        "event_kind": "message.file",
        "admitted_ns": 2600,
        "file_sha256": digest,
        "size_bytes": 65536,
    }
    receipt = gate._file_receipt_entry([full_receipt], digest)
    assert set(receipt) == gate.FILE_RECEIPT_KEYS
    assert receipt["file_sha256"] == digest
    assert gate._file_receipt_entry([full_receipt], "b" * 64) is None
    full_refusal = {
        "event_id": "event-ro",
        "text_sha256": "",
        "provenance": "live",
        "channel": "group:6",
        "event_kind": "message.file",
        "admitted_ns": 2800,
        "unavailable_reason": "oversized",
        "declared_size": 1048576 + 131072,
    }
    refusal = gate._file_refusal_entry([full_refusal], 1048576 + 131072)
    assert set(refusal) == gate.FILE_REFUSAL_KEYS
    assert refusal["unavailable_reason"] == "oversized"
    assert gate._file_refusal_entry([full_refusal], 1) is None
    with_bytes = {**full_refusal, "file_sha256": "c" * 64}
    assert gate._file_refusal_entry([with_bytes], 1048576 + 131072) is None
    wrong_reason = {**full_refusal, "unavailable_reason": "policy_disabled"}
    assert gate._file_refusal_entry([wrong_reason], 1048576 + 131072) is None


def test_media_rendering_carries_a_retained_descriptor():
    descriptor = {
        "kind": "file",
        "filename": "camp-abc-file.bin",
        "mime_type": "application/octet-stream",
        "size_bytes": 65536,
        "content_ref": "sha256:" + "d" * 64,
    }

    def provenance(event_id):
        return SimpleNamespace(
            event_id=event_id,
            target_adapter="qualifytwo",
            target_channel="group:5",
            delivery_plan_id=None,
            outbox_id=None,
            attempt_number=1,
            plan_id=None,
        )

    rendering = gate._rendered(
        "event-f",
        "qualifytwo",
        "group:5",
        9,
        "caption",
        provenance("event-f"),
        attachment_descriptor=descriptor,
    )
    assert rendering.payload["attachment"] == descriptor
    plain = gate._rendered(
        "event-t", "qualifytwo", "group:5", 9, "text", provenance("event-t")
    )
    assert "attachment" not in plain.payload

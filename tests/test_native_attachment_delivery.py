"""Outbound attachment delivery: rendering, seam transfer, and fake parity.

``message.file`` events render as a file send whose wire payload is the
existing text contract plus the retained descriptor — no bytes, no source
paths. Delivery loads the retained bytes through the runtime-injected seam
under the policy budget, stages them for the native send, and cleans the
staging file afterwards. An unavailable descriptor fails closed in the
renderer; it never substitutes text for a file.
"""

import asyncio
import os
from pathlib import Path

import pytest
from conftest import (
    NOW,
    NativeSession,
    StoredContent,
    attachment_seam,
    context_with,
    item,
    stored_content_stub,
    wait_until,
)
from medre.core.contracts.adapter import AdapterPermanentError, AdapterSendError
from medre.core.events.attachments import ATTACHMENT_PAYLOAD_KEY
from medre.core.events.canonical import CanonicalEvent
from medre.core.events.delivery import DeliveryAttemptProvenance
from medre.core.events.metadata import EventMetadata
from medre.core.ingress.content import StoredAttachmentContent
from medre.core.rendering.renderer import RenderingContext, RenderingResult

from medre.adapters.simplexchat import adapter as adapter_module
from medre.adapters.simplexchat.adapter import (
    SimplexChatAdapter,
    _staged_filename,
    _write_durable,
    validate_payload,
)
from medre.adapters.simplexchat.codec import SimplexChatCodec
from medre.adapters.simplexchat.config import SimplexChatConfig
from medre.adapters.simplexchat.fake import FakeSimplexChatAdapter
from medre.adapters.simplexchat.renderer import (
    SimplexAttachmentUnavailableError,
    SimplexChatRenderer,
)
from medre.adapters.simplexchat.state import HandoffLedger

CONTENT_REF = "sha256:" + "ab" * 32


def file_event(*, body="see attached", descriptor=None):
    if descriptor is None:
        descriptor = {
            "kind": "file",
            "filename": "report.pdf",
            "mime_type": "application/pdf",
            "size_bytes": 4,
            "content_ref": CONTENT_REF,
        }
    return CanonicalEvent(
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
        payload={"body": body, ATTACHMENT_PAYLOAD_KEY: descriptor},
        source_native_ref=None,
        metadata=EventMetadata(),
    )


def render_context(**overrides):
    values = {
        "delivery_strategy": "direct",
        "target_adapter": "sx",
        "target_channel": "group:1",
        "target_platform": "simplexchat",
    }
    values.update(overrides)
    return RenderingContext(**values)


def media_provenance():
    return DeliveryAttemptProvenance(
        "evt-file", "plan-media", "sx", "group:1", "outbox-media", 1, "live"
    )


async def rendered_media(event=None, **context):
    config = SimplexChatConfig("sx", chats=("group:1",), relay_prefix="")
    renderer = SimplexChatRenderer({"sx": config})
    event = event if event is not None else file_event()
    return await renderer.render(event, render_context(**context))


def media_result(**payload):
    return RenderingResult(
        event_id="evt-file",
        target_adapter="sx",
        target_channel="group:1",
        attempt_provenance=media_provenance(),
        payload={
            "text": "see attached",
            "chat_type": "group",
            "chat_id": 1,
            ATTACHMENT_PAYLOAD_KEY: {
                "kind": "file",
                "filename": "report.pdf",
                "size_bytes": 4,
                "content_ref": CONTENT_REF,
            },
            **payload,
        },
    )


async def test_staging_synchronizes_bytes_and_directory_entries(tmp_path, monkeypatch):
    """The staged source is synchronized before the send can record it.

    Native acceptance is durable the moment the send returns and an
    accepted handoff never resubmits, so the staged bytes must reach
    storage — file contents and the directory entries that name them —
    before the path is recorded or submitted.
    """
    prefix = tmp_path / "profile"
    prefix.with_name("profile_chat.db").touch()
    config = SimplexChatConfig(
        "sx",
        database_prefix=str(prefix),
        state_dir=str(tmp_path / "state"),
        chats=("group:1",),
        relay_prefix="",
    )
    adapter = SimplexChatAdapter(config)
    synced: list[str] = []
    real_open = os.open

    def recording_open(path, *args, **kwargs):
        synced.append(os.fspath(path))
        return real_open(path, *args, **kwargs)

    monkeypatch.setattr("medre.adapters.simplexchat.adapter.os.open", recording_open)
    staged = await adapter._stage_attachment(b"staged-bytes", "report.bin")
    monkeypatch.undo()
    assert staged.name == "report.bin"
    assert staged.read_bytes() == b"staged-bytes"
    # Exactly the created entry chain is directory-fsynced, in order from
    # the staged file outward: its private staging directory, the snd
    # parent, the attachments parent the first send creates, and the
    # state directory rooting the tree — not some other target set.
    assert synced == [
        str(staged.parent),
        str(staged.parent.parent),
        str(staged.parent.parent.parent),
        str(config.state_dir),
    ]


def test_staged_basename_is_bounded_by_encoded_bytes():
    """Staging bounds the basename by encoded bytes, not characters.

    Filesystem components bound names by bytes (255 on common systems):
    a descriptor name whose UTF-8 form exceeds the staging budget is
    truncated at a character boundary, so staging cannot fail with
    ENAMETOOLONG and pin every retry of the send. The empty-name
    fallback is preserved.
    """
    name = _staged_filename("冷" * 100)
    encoded = name.encode("utf-8")
    assert 0 < len(encoded) <= 200
    assert name != "attachment.bin"
    assert _staged_filename("x" * 400).encode("utf-8") == b"x" * 200
    assert _staged_filename("") == "attachment.bin"
    assert _staged_filename(None) == "attachment.bin"


def live_adapter(tmp_path, seam=None, session=None):
    prefix = tmp_path / "profile"
    prefix.with_name("profile_chat.db").touch()
    config = SimplexChatConfig(
        "sx",
        database_prefix=str(prefix),
        state_dir=str(tmp_path / "state"),
        chats=("group:1",),
        relay_prefix="",
        poll_interval_seconds=0.01,
    )
    session = session if session is not None else NativeSession(config)
    from conftest import context_with

    ctx, _ = context_with(attachments=seam)()
    adapter = SimplexChatAdapter(config, session_factory=lambda _: session)
    adapter.ctx = ctx
    adapter.state = "healthy"
    adapter.session = session
    adapter.ledger = HandoffLedger(tmp_path / "ledger.db")
    adapter.codec = SimplexChatCodec(config, "p1")
    return adapter, session, ctx


async def test_renders_media_payload_with_retained_descriptor():
    result = await rendered_media()
    assert result.payload["text"] == "see attached"
    assert result.payload["chat_type"] == "group"
    descriptor = result.payload[ATTACHMENT_PAYLOAD_KEY]
    assert descriptor["content_ref"] == CONTENT_REF
    assert descriptor["filename"] == "report.pdf"


async def test_empty_caption_falls_back_to_the_filename():
    result = await rendered_media(file_event(body=""))
    assert result.payload["text"] == "report.pdf"


async def test_unavailable_descriptor_fails_closed():
    event = file_event(
        descriptor={
            "kind": "file",
            "filename": "report.pdf",
            "unavailable_reason": "quota_exceeded",
        }
    )
    with pytest.raises(SimplexAttachmentUnavailableError, match="quota_exceeded"):
        await rendered_media(event)


async def test_missing_descriptor_fails_closed():
    import msgspec

    event = msgspec.structs.replace(file_event(), payload={"body": "x"})
    with pytest.raises(SimplexAttachmentUnavailableError, match="not_retained"):
        await rendered_media(event)


def test_validate_payload_accepts_media_contract():
    config = SimplexChatConfig("sx", chats=("group:1",), relay_prefix="")
    result = media_result()
    result.payload["text"] = ""
    kind, number, text, reply_ref, fallback = validate_payload(result, config)
    assert (kind, number, text, reply_ref, fallback) == ("group", 1, "", None, None)


def test_validate_payload_refuses_unavailable_media():
    config = SimplexChatConfig("sx", chats=("group:1",), relay_prefix="")
    result = media_result(
        **{
            ATTACHMENT_PAYLOAD_KEY: {
                "kind": "file",
                "filename": "report.pdf",
                "unavailable_reason": "policy_disabled",
            }
        }
    )
    with pytest.raises(AdapterPermanentError, match="policy_disabled"):
        validate_payload(result, config)


async def test_deliver_loads_bytes_through_the_seam_and_sends(tmp_path):
    seam = attachment_seam(content=stored_content_stub(b"ABCD"))
    adapter, session, ctx = live_adapter(tmp_path, seam)
    try:
        handoff = await adapter.deliver(media_result())
        (call,) = session.sent_files
        staging = Path(call["file_path"])
        assert staging.parent.parent == tmp_path / "state" / "attachments" / "snd"
        assert staging.parent.name != ""
        # The staged basename keeps the descriptor's filename: the pinned
        # sender advertises takeFileName of the staged path to the peer.
        assert staging.name == "report.pdf"
        assert call["chat_type"] == "group"
        assert call["text"] == "see attached"
        # The staged source outlives the handoff: the pinned sender reads
        # and encrypts it on a background worker after the send returns,
        # and the start sweep owns its release.
        assert await asyncio.to_thread(os.path.exists, staging)
        assert await asyncio.to_thread(staging.read_bytes) == b"ABCD"
        ((outbox, attempt, request, native_id, staged),) = (
            adapter.ledger.staged_handoffs()
        )
        assert staged == str(staging)
        assert native_id.endswith("item:100")
        assert handoff.native_message_id.endswith("item:100")
    finally:
        adapter.ledger.close()


async def test_deliver_staging_failure_releases_the_reservation(tmp_path):
    seam = attachment_seam(content=stored_content_stub(b"ABCD"))
    adapter, session, ctx = live_adapter(tmp_path, seam)
    try:
        # The send scratch path is occupied by a regular file, so the
        # staging write fails before any native command bytes.
        scratch = tmp_path / "state" / "attachments"
        await asyncio.to_thread(scratch.mkdir, 0o700, True, True)
        await asyncio.to_thread((scratch / "snd").write_bytes, b"occupied")
        with pytest.raises(AdapterSendError, match="staging failed"):
            await adapter.deliver(media_result())
        assert session.sent == []
        # Nothing reached the native queue, so the attempt stays retryable.
        reserved, _ = adapter.ledger.reserve(media_provenance(), "group:1", "x")
        assert reserved
    finally:
        adapter.ledger.close()


async def test_deliver_ledger_stage_failure_reclaims_the_source(tmp_path, monkeypatch):
    """A ledger bind failure leaves no orphan source or reservation.

    The staged file exists before the ledger records it; a failed stage
    write sent nothing, so the unsent reservation releases, the private
    staging directory is removed, and the failure stays retryable.
    """
    seam = attachment_seam(content=stored_content_stub(b"ABCD"))
    adapter, session, ctx = live_adapter(tmp_path, seam)

    def fail_stage(provenance, staged_path):
        raise OSError("ledger unavailable")

    monkeypatch.setattr(adapter.ledger, "stage", fail_stage)
    try:
        with pytest.raises(AdapterSendError, match="attachment staging failed"):
            await adapter.deliver(media_result())
        assert session.sent == []
        assert adapter.ledger.staged_handoffs() == []
        snd = tmp_path / "state" / "attachments" / "snd"
        assert not snd.exists() or not any(snd.iterdir())
        reserved, _ = adapter.ledger.reserve(media_provenance(), "group:1", "x")
        assert reserved
    finally:
        adapter.ledger.close()


async def test_deliver_oversized_belt_keeps_its_reason_and_releases(tmp_path):
    seam = attachment_seam(
        content=stored_content_stub(b"ABCDEF"), max_attachment_bytes=4
    )
    adapter, session, ctx = live_adapter(tmp_path, seam)
    try:
        with pytest.raises(
            AdapterPermanentError, match="attachment_unavailable:oversized"
        ):
            await adapter.deliver(media_result())
        assert session.sent == []
        reserved, _ = adapter.ledger.reserve(media_provenance(), "group:1", "x")
        assert reserved
    finally:
        adapter.ledger.close()


async def test_deliver_unnamed_retained_file_uses_the_fallback_basename(tmp_path):
    """A retained descriptor without a filename still stages a native basename.

    The staged path's final component becomes the recipient-visible file
    name, so an unnamed content-addressed attachment uses the stable
    ``attachment.bin`` fallback instead of failing on a missing name.
    """
    seam = attachment_seam(content=stored_content_stub(b"ABCD"))
    adapter, session, ctx = live_adapter(tmp_path, seam)
    try:
        result = media_result(
            **{
                ATTACHMENT_PAYLOAD_KEY: {
                    "kind": "file",
                    "size_bytes": 4,
                    "content_ref": CONTENT_REF,
                }
            }
        )
        handoff = await adapter.deliver(result)
        (call,) = session.sent_files
        staging = Path(call["file_path"])
        assert staging.name == "attachment.bin"
        assert await asyncio.to_thread(staging.read_bytes) == b"ABCD"
        ((_, _, _, native_id, staged),) = adapter.ledger.staged_handoffs()
        assert staged == str(staging)
        assert native_id.endswith(":item:100")
        assert handoff.native_message_id.endswith(":item:100")
    finally:
        adapter.ledger.close()


class GatedContent:
    """Content access that blocks inside the load until the test releases it."""

    def __init__(self, blob: bytes = b"ABCD") -> None:
        self.blob = blob
        self.entered = asyncio.Event()
        self.gate = asyncio.Event()

    async def load_for_event(self, event_id, content_ref):
        self.entered.set()
        await self.gate.wait()
        return StoredAttachmentContent(
            content_ref=content_ref, size_bytes=len(self.blob), data=self.blob
        )


class StalledLoad:
    """Retained content whose load blocks in a worker past any deadline."""

    def __init__(self, inner, started, release):
        self.inner = inner
        self.started = started
        self.release = release

    async def load_for_event(self, event_id, content_ref):
        await asyncio.to_thread(self._stall)
        return await self.inner.load_for_event(event_id, content_ref)

    def _stall(self):
        self.started.set()
        self.release.wait(5.0)


async def test_deliver_deadline_keeps_the_permit_until_the_load_stops(tmp_path):
    """A stalled retained load past the deadline still counts against the cap."""
    import threading
    import time

    from medre.core.ingress.content import AttachmentTransferPermitTimeoutError

    started = threading.Event()
    release = threading.Event()
    content = StalledLoad(stored_content_stub(b"ABCD"), started, release)
    seam = attachment_seam(transfer_timeout_seconds=0.05, content=content)
    adapter, session, ctx = live_adapter(tmp_path, seam)
    try:
        start = time.monotonic()
        with pytest.raises(AdapterSendError, match="timed out"):
            await adapter.deliver(media_result())
        # The configured deadline surfaces well below the simulated
        # five-second load; the load itself is still draining in its
        # worker.
        assert time.monotonic() - start < 1.0
        assert await asyncio.to_thread(started.wait, 5.0)
        # The permit stays held while the load runs: no replacement
        # transfer can start in its place.
        with pytest.raises(AttachmentTransferPermitTimeoutError):
            async with seam.permits.acquire():
                pass
        release.set()
        deadline = time.monotonic() + 5.0
        while True:
            try:
                async with seam.permits.acquire():
                    break
            except AttachmentTransferPermitTimeoutError:
                assert (
                    time.monotonic() < deadline
                ), "the reaper never released the transfer permit"
                await asyncio.sleep(0.05)
    finally:
        adapter.ledger.close()


async def test_deliver_cancellation_keeps_the_load_permit(tmp_path):
    """A cancelled staging wait hands the permit to the reaper like a deadline."""
    import threading
    import time

    from medre.core.ingress.content import AttachmentTransferPermitTimeoutError

    started = threading.Event()
    release = threading.Event()
    content = StalledLoad(stored_content_stub(b"ABCD"), started, release)
    seam = attachment_seam(transfer_timeout_seconds=5.0, content=content)
    adapter, session, ctx = live_adapter(tmp_path, seam)
    try:
        delivery = asyncio.ensure_future(adapter.deliver(media_result()))
        assert await asyncio.to_thread(started.wait, 5.0)
        delivery.cancel()
        with pytest.raises(asyncio.CancelledError):
            await delivery
        # The shielded load keeps running, and its permit keeps counting.
        with pytest.raises(AttachmentTransferPermitTimeoutError):
            async with seam.permits.acquire():
                pass
        release.set()
        deadline = time.monotonic() + 5.0
        while True:
            try:
                async with seam.permits.acquire():
                    break
            except AttachmentTransferPermitTimeoutError:
                assert time.monotonic() < deadline, "permit leaked after cancel"
                await asyncio.sleep(0.05)
    finally:
        adapter.ledger.close()


async def test_cancelled_before_the_send_trigger_releases_the_reservation(tmp_path):
    """Cancellation during seam load/staging stays replayable."""
    content = GatedContent()
    adapter, session, ctx = live_adapter(tmp_path, attachment_seam(content=content))
    try:
        task = asyncio.create_task(adapter.deliver(media_result()))
        await asyncio.wait_for(content.entered.wait(), 1)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert session.sent == []
        # The unsubmitted reservation releases cleanly for the retry
        # instead of stranding it behind a permanently uncertain verdict.
        reserved, _ = adapter.ledger.reserve(media_provenance(), "group:1", "x")
        assert reserved
    finally:
        adapter.ledger.close()


async def test_cancelled_queued_send_releases_the_reservation(tmp_path):
    """A send cancelled before its request was written stays replayable.

    The session marks a cancellation that unwound before the write — the
    lock queue — so a queued send cannot strand an uncertain reservation
    for command bytes that never existed: the unsent reservation releases
    and the staged source is reclaimed, exactly like the pre-wire
    refusals.
    """
    from medre.adapters.simplexchat.session import PreWriteCancellation

    content = StoredContent()
    content.retain("evt-file", CONTENT_REF, b"ABCD")
    adapter, session, ctx = live_adapter(tmp_path, attachment_seam(content=content))
    original_call = session.call
    queued = asyncio.Event()

    async def gated_call(op, **args):
        if op == "send":
            queued.set()
            try:
                await asyncio.Event().wait()  # cancelled while queued
            except asyncio.CancelledError:
                # The real session raises this for a cancellation that
                # unwound before the request was written.
                raise PreWriteCancellation from None
        return await original_call(op, **args)

    session.call = gated_call
    try:
        task = asyncio.create_task(adapter.deliver(media_result()))
        await asyncio.wait_for(queued.wait(), 1)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert session.sent == []
        # Nothing was written, so the reservation releases for the retry.
        reserved, _ = adapter.ledger.reserve(media_provenance(), "group:1", "x")
        assert reserved
        snd = tmp_path / "state" / "attachments" / "snd"
        assert not snd.exists() or not any(snd.iterdir())
    finally:
        adapter.ledger.close()


@pytest.mark.parametrize("blocked", ["mkdir", "write"])
async def test_cancelled_staging_waits_for_in_flight_file_operation(
    tmp_path, monkeypatch, blocked
):
    """Cancellation drains the started filesystem operation before cleanup.

    Cancelling a ``to_thread`` operation does not stop its thread: cleanup
    must wait for the worker to finish before removing the directory, so
    neither a late ``mkdir`` nor a partial write can land after removal.
    """
    import shutil
    import threading

    adapter, session, ctx = live_adapter(tmp_path)
    started = threading.Event()
    release = threading.Event()
    finished = threading.Event()
    real_mkdir = Path.mkdir
    real_write_durable = _write_durable
    real_to_thread = asyncio.to_thread

    async def immediate_cleanup(func, *args):
        if func is shutil.rmtree:
            func(*args)
            return None
        return await real_to_thread(func, *args)

    def gated_mkdir(self, *args, **kwargs):
        if blocked == "mkdir":
            started.set()
            assert release.wait(5)
            try:
                return real_mkdir(self, *args, **kwargs)
            finally:
                finished.set()
        return real_mkdir(self, *args, **kwargs)

    def gated_write(path, data):
        started.set()
        assert release.wait(5)
        try:
            return real_write_durable(path, data)
        finally:
            finished.set()

    monkeypatch.setattr(Path, "mkdir", gated_mkdir)
    monkeypatch.setattr(adapter_module, "_write_durable", gated_write)
    # Run the cleanup removal inline so the old ordering (removal before the
    # blocked worker lands) deterministically completes while the barrier is
    # held; the fixed ordering still cannot reach it until the worker drains.
    monkeypatch.setattr(asyncio, "to_thread", immediate_cleanup)
    try:
        task = asyncio.create_task(adapter._stage_attachment(b"ABCD", "report.pdf"))
        assert await asyncio.wait_for(asyncio.to_thread(started.wait, 1), 2)
        task.cancel()
        # Let the cancellation reach the cleanup arm while the worker
        # operation is still held behind the release barrier.
        for _ in range(5):
            await asyncio.sleep(0)
        assert not task.done()
        release.set()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert await asyncio.to_thread(finished.wait, 1)
        snd = tmp_path / "state" / "attachments" / "snd"
        assert not snd.exists() or not any(snd.iterdir())
    finally:
        release.set()
        adapter.ledger.close()


async def test_cancelled_after_the_send_trigger_keeps_the_reservation(tmp_path):
    """Cancellation after the send trigger stays uncertain."""
    content = StoredContent()
    content.retain("evt-file", CONTENT_REF, b"ABCD")
    adapter, session, ctx = live_adapter(tmp_path, attachment_seam(content=content))
    original_call = session.call
    on_wire = asyncio.Event()

    async def gated_call(op, **args):
        if op == "send":
            on_wire.set()
            await asyncio.Event().wait()  # cancelled instead of completing
        return await original_call(op, **args)

    session.call = gated_call
    try:
        task = asyncio.create_task(adapter.deliver(media_result()))
        await asyncio.wait_for(on_wire.wait(), 1)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert session.sent == []
        # The trigger was issued, so the native queue may hold the send:
        # the reservation and its staged source stand for the uncertain
        # path and the start sweep instead of replaying a live send.
        reserved, native_id = adapter.ledger.reserve(
            media_provenance(), "group:1", "see attached", content_ref=CONTENT_REF
        )
        assert reserved is False and native_id is None
        ((_, _, _, row_native_id, staged),) = adapter.ledger.staged_handoffs()
        assert row_native_id is None
        assert await asyncio.to_thread(os.path.exists, staged)
    finally:
        adapter.ledger.close()


def resumable(tmp_path, seam, session, config=None):
    """A restart-shaped adapter over the same durable state directory.

    ``live_adapter`` pre-wires the session for handoff tests that never
    start; a restart-shaped instance drops that wiring and lets ``start``
    reopen the ledger and inbox at the same durable paths, so staged
    rows survive the restart.
    """
    resumed, _, ctx = live_adapter(tmp_path, seam, session)
    resumed.ledger.close()
    resumed.session = None
    resumed.state = "unknown"
    return resumed, ctx


def sent_item(number=100, *, status="sndComplete", source=None):
    row = item(
        number,
        chatDir={"type": "groupSnd"},
        content={
            "type": "sndMsgContent",
            "msgContent": {"type": "file", "text": "see attached"},
        },
    )
    native_file: dict[str, object] = {
        "fileId": 900,
        "fileName": "report.pdf",
        "fileSize": 4,
        "fileStatus": {"type": status},
        "fileProtocol": "XFTP",
    }
    if source is not None:
        native_file["fileSource"] = source
    row["file"] = native_file
    return row


async def test_start_sweep_releases_staged_source_past_its_native_boundary(
    tmp_path,
):
    seam = attachment_seam(content=stored_content_stub(b"ABCD"))
    session = NativeSession(
        SimplexChatConfig("sx", chats=("group:1",), relay_prefix="")
    )
    adapter, ctx = resumable(tmp_path, seam, session)
    await adapter.start(ctx)
    try:
        await adapter.deliver(media_result())
        (call,) = session.sent_files
        staging = Path(call["file_path"])
        assert await asyncio.to_thread(os.path.exists, staging)
    finally:
        await adapter.stop()
    # The pinned sender finished with the source: its item re-reads with a
    # status past sndStored, and the next start's sweep reclaims the file.
    session.rows = [sent_item(100, status="sndComplete")]
    session.started = False  # a fresh native process
    resumed, resumed_ctx = resumable(tmp_path, seam, session)
    await resumed.start(resumed_ctx)
    try:
        assert not await asyncio.to_thread(os.path.exists, staging)
        assert resumed.ledger.staged_handoffs() == []
        assert resumed.outbound_staged_swept == 1
    finally:
        await resumed.stop()


async def test_start_sweep_keeps_a_row_rmtree_could_not_finish(tmp_path, monkeypatch):
    """A stage row survives a sweep whose directory removal did not finish.

    ``rmtree`` runs with ``ignore_errors`` and can leave the staged
    directory behind — a file still held open, a lost race with a late
    write — while the ledger row still names that live source. Clearing
    the row anyway would orphan the directory, since no later sweep looks
    at a row the ledger dropped. A pass whose removal left the parent in
    place logs and keeps the row for the next sweep.
    """
    import shutil

    seam = attachment_seam(content=stored_content_stub(b"ABCD"))
    session = NativeSession(
        SimplexChatConfig("sx", chats=("group:1",), relay_prefix="")
    )
    adapter, ctx = resumable(tmp_path, seam, session)
    await adapter.start(ctx)
    try:
        await adapter.deliver(media_result())
        (call,) = session.sent_files
        staging = Path(call["file_path"])
    finally:
        await adapter.stop()
    session.rows = [sent_item(100, status="sndComplete")]
    session.started = False  # a fresh native process
    real_rmtree = shutil.rmtree
    sweep_root = staging.parent

    def skip_staged_directory(path, ignore_errors=False):
        if str(path) == str(sweep_root):
            return  # the removal never completes: the directory survives
        return real_rmtree(path, ignore_errors=ignore_errors)

    monkeypatch.setattr(shutil, "rmtree", skip_staged_directory)
    resumed, resumed_ctx = resumable(tmp_path, seam, session)
    await resumed.start(resumed_ctx)
    try:
        assert await asyncio.to_thread(os.path.exists, staging)
        outbox, attempt, _request, _native_id, staged = (
            resumed.ledger.staged_handoffs()[0]
        )
        assert staged == str(staging)
        assert resumed.outbound_staged_swept == 0
    finally:
        await resumed.stop()


async def test_start_sweep_keeps_a_source_still_at_snd_stored(tmp_path):
    seam = attachment_seam(content=stored_content_stub(b"ABCD"))
    session = NativeSession(
        SimplexChatConfig("sx", chats=("group:1",), relay_prefix="")
    )
    adapter, ctx = resumable(tmp_path, seam, session)
    await adapter.start(ctx)
    try:
        await adapter.deliver(media_result())
        (call,) = session.sent_files
        staging = Path(call["file_path"])
    finally:
        await adapter.stop()
    session.rows = [sent_item(100, status="sndStored")]
    session.started = False  # a fresh native process
    resumed, resumed_ctx = resumable(tmp_path, seam, session)
    await resumed.start(resumed_ctx)
    try:
        # The sender may still be reading the source; the sweep keeps it
        # durable and the ledger row keeps pointing at it.
        assert await asyncio.to_thread(os.path.exists, staging)
        assert len(resumed.ledger.staged_handoffs()) == 1
        assert resumed.outbound_staged_swept == 0
    finally:
        await resumed.stop()


async def test_start_sweep_keeps_a_constructor_seeded_snd_stored_source(tmp_path):
    """Constructor-seeded version rows preserve the live CIFile status.

    A file row present when ``NativeSession`` is constructed also seeds a
    version entry; the lookup must still return the live row's CIFile so
    ``sndStored`` retains the staged source instead of taking the
    file-less release path.
    """
    seam = attachment_seam(content=stored_content_stub(b"ABCD"))
    session = NativeSession(
        SimplexChatConfig("sx", chats=("group:1",), relay_prefix="")
    )
    adapter, ctx = resumable(tmp_path, seam, session)
    await adapter.start(ctx)
    try:
        await adapter.deliver(media_result())
        (call,) = session.sent_files
        staging = Path(call["file_path"])
    finally:
        await adapter.stop()
    seeded = NativeSession(
        SimplexChatConfig("sx", chats=("group:1",), relay_prefix=""),
        [sent_item(100, status="sndStored")],
    )
    resumed, resumed_ctx = resumable(tmp_path, seam, seeded)
    await resumed.start(resumed_ctx)
    try:
        assert await asyncio.to_thread(os.path.exists, staging)
        assert len(resumed.ledger.staged_handoffs()) == 1
        assert resumed.outbound_staged_swept == 0
    finally:
        await resumed.stop()


async def test_start_sweep_keeps_a_source_when_the_exact_read_is_unverified(
    tmp_path,
):
    """An inconclusive exact-item read keeps the staged source durable.

    The typed ``unverified`` outcome covers failed reads and malformed
    replies; unlike a page read's silence it never hints at absence, so
    the source stays until a sweep can verify the item's transfer state.
    """
    seam = attachment_seam(content=stored_content_stub(b"ABCD"))
    session = NativeSession(
        SimplexChatConfig("sx", chats=("group:1",), relay_prefix="")
    )
    adapter, ctx = resumable(tmp_path, seam, session)
    await adapter.start(ctx)
    try:
        await adapter.deliver(media_result())
        (call,) = session.sent_files
        staging = Path(call["file_path"])
    finally:
        await adapter.stop()
    session.rows = [sent_item(100, status="sndComplete")]
    session.versions[100] = {"outcome": "unverified"}
    session.started = False  # a fresh native process
    resumed, resumed_ctx = resumable(tmp_path, seam, session)
    await resumed.start(resumed_ctx)
    try:
        assert await asyncio.to_thread(os.path.exists, staging)
        assert resumed.outbound_staged_swept == 0
    finally:
        await resumed.stop()


async def test_start_sweep_releases_a_source_whose_item_vanished(tmp_path):
    """The store's authoritative absence verdict releases the source.

    A cancelled transfer leaves no item behind; the exact lookup's typed
    ``absent`` outcome is the store's own verdict that nothing reads the
    staged source anymore, so the sweep reclaims it without waiting for
    a status row that will never come.
    """
    seam = attachment_seam(content=stored_content_stub(b"ABCD"))
    session = NativeSession(
        SimplexChatConfig("sx", chats=("group:1",), relay_prefix="")
    )
    adapter, ctx = resumable(tmp_path, seam, session)
    await adapter.start(ctx)
    try:
        await adapter.deliver(media_result())
        (call,) = session.sent_files
        staging = Path(call["file_path"])
        assert await asyncio.to_thread(os.path.exists, staging)
    finally:
        await adapter.stop()
    session.versions[100] = {"outcome": "absent"}
    session.started = False  # a fresh native process
    resumed, resumed_ctx = resumable(tmp_path, seam, session)
    await resumed.start(resumed_ctx)
    try:
        assert not await asyncio.to_thread(os.path.exists, staging)
        assert resumed.ledger.staged_handoffs() == []
        assert resumed.outbound_staged_swept == 1
    finally:
        await resumed.stop()


async def test_idle_cycle_sweep_releases_a_completed_source_without_restart(
    tmp_path, monkeypatch
):
    """Completed staged sends reclaim during operation, not only at restart.

    A persistent bridge otherwise retains every outgoing attachment's
    bytes until the next restart. The run loop's bounded idle cadence
    walks the same verified boundary as the start sweep, so a source
    whose item moved past ``sndStored`` is reclaimed while the adapter
    keeps serving.
    """
    monkeypatch.setattr(
        "medre.adapters.simplexchat.adapter._STAGED_SWEEP_SECONDS", 0.05
    )
    seam = attachment_seam(content=stored_content_stub(b"ABCD"))
    session = NativeSession(
        SimplexChatConfig(
            "sx", chats=("group:1",), relay_prefix="", poll_interval_seconds=0.01
        )
    )
    adapter, ctx = resumable(tmp_path, seam, session)
    await adapter.start(ctx)
    try:
        await adapter.deliver(media_result())
        (call,) = session.sent_files
        staging = Path(call["file_path"])
        assert await asyncio.to_thread(os.path.exists, staging)
        # The pinned sender finished with the source mid-session: the
        # next idle sweep reclaims it without a restart.
        session.rows = [sent_item(100, status="sndComplete")]
        # The sweep removes the source inside one awaited rmtree, so its
        # file can vanish before the row clears; the release contract —
        # not a mid-removal file observation — is the deterministic wait.
        await wait_until(lambda: not adapter.ledger.staged_handoffs())
        assert not await asyncio.to_thread(os.path.exists, staging)
        assert adapter.ledger.staged_handoffs() == []
        assert adapter.outbound_staged_swept == 1
    finally:
        await adapter.stop()


async def test_start_sweep_matches_an_uncertain_rows_staged_source(tmp_path):
    seam = attachment_seam(content=stored_content_stub(b"ABCD"))
    session = NativeSession(
        SimplexChatConfig("sx", chats=("group:1",), relay_prefix="")
    )
    adapter, ctx = resumable(tmp_path, seam, session)
    await adapter.start(ctx)
    try:
        provenance = media_provenance()
        reserved, _ = adapter.ledger.reserve(provenance, "group:1", "uncertain")
        assert reserved
        root = tmp_path / "state" / "attachments" / "snd" / ("b" * 32)
        await asyncio.to_thread(root.mkdir, 0o700, True, True)
        staged = root / "report.pdf"
        await asyncio.to_thread(staged.write_bytes, b"ABCD")
        adapter.ledger.stage(provenance, str(staged))
    finally:
        await adapter.stop()
    # The uncertain send did reach the queue: the channel's newest page
    # names the staged path and its item has moved past sndStored, so the
    # sweep releases the file without a native identity in the ledger.
    session.rows = [
        sent_item(100, status="sndComplete", source={"filePath": str(staged)})
    ]
    session.started = False  # a fresh native process
    resumed, resumed_ctx = resumable(tmp_path, seam, session)
    await resumed.start(resumed_ctx)
    try:
        assert not staged.exists()
    finally:
        await resumed.stop()


async def test_staged_sweep_pass_visits_its_bound_and_resumes_the_rest(
    tmp_path, monkeypatch
):
    """One sweep pass visits at most its row bound, then resumes the rest.

    A sweep whose loop walked every staged row would pin the drain's event
    polling behind a large backlog: the worker's buffer holds a fixed
    record count and overflow stops the owner. Each pass walks the row
    bound from a rotating cursor, and rows it does not reach sweep on the
    next idle cycle.
    """
    monkeypatch.setattr(
        "medre.adapters.simplexchat.adapter._STAGED_SWEEP_SECONDS", 0.05
    )
    seam = attachment_seam(content=stored_content_stub(b"ABCD"))
    session = NativeSession(
        SimplexChatConfig(
            "sx", chats=("group:1",), relay_prefix="", poll_interval_seconds=0.01
        )
    )
    # Forty staged sends with native identities, every item's store
    # verdict authoritative absence: each probed row releases its source.
    ledger = HandoffLedger(tmp_path / "state" / "handoffs.sqlite")
    for i in range(40):
        provenance = DeliveryAttemptProvenance(
            "evt-file", "plan-media", "sx", "group:1", f"outbox-{i}", 1, "live"
        )
        reserved, _ = ledger.reserve(provenance, "group:1", "see attached")
        assert reserved
        staged = tmp_path / "state" / "attachments" / "snd" / f"{i:02d}" / "report.pdf"
        await asyncio.to_thread(staged.parent.mkdir, 0o700, True, True)
        await asyncio.to_thread(staged.write_bytes, b"ABCD")
        ledger.stage(provenance, str(staged))
        ledger.accepted(provenance, f"p1:user:1:group:1:item:{100 + i}")
    ledger.close()
    session.versions.update({100 + i: {"outcome": "absent"} for i in range(40)})
    adapter, ctx = resumable(tmp_path, seam, session)
    await adapter.start(ctx)
    try:
        # The start sweep is one bounded pass: 32 exact lookups, not 40.
        probed = [
            args["item_id"] for op, args in session.calls if op == "item_versions"
        ]
        assert len(probed) == 32
        assert len(set(probed)) == 32
        assert len(adapter.ledger.staged_handoffs()) == 8
        assert adapter.outbound_staged_swept == 32
        # The next idle cycle resumes the cursor at the unvisited rows
        # instead of re-probing the ones this pass already swept.
        await wait_until(lambda: not adapter.ledger.staged_handoffs())
        resumed = [
            args["item_id"] for op, args in session.calls if op == "item_versions"
        ][len(probed) :]
        assert set(resumed) == {100 + i for i in range(40)} - set(probed)
        assert adapter.outbound_staged_swept == 40
    finally:
        await adapter.stop()


async def test_deliver_policy_disabled_fails_permanent(tmp_path):
    adapter, session, ctx = live_adapter(tmp_path, seam=None)
    try:
        with pytest.raises(AdapterPermanentError, match="policy_disabled"):
            await adapter.deliver(media_result())
        assert session.sent == []
    finally:
        adapter.ledger.close()


async def test_deliver_content_unavailable_fails_permanent(tmp_path):
    seam = attachment_seam()
    seam.content.refuse(CONTENT_REF, "integrity_failed")
    adapter, session, ctx = live_adapter(tmp_path, seam)
    try:
        with pytest.raises(AdapterPermanentError, match="integrity_failed"):
            await adapter.deliver(media_result())
        assert session.sent == []
    finally:
        adapter.ledger.close()


async def test_deliver_permit_contention_is_transient(tmp_path):
    seam = attachment_seam(max_concurrent=1, transfer_timeout_seconds=0.05)
    adapter, session, ctx = live_adapter(tmp_path, seam)
    holder = seam.permits.acquire()
    await holder.__aenter__()
    try:
        with pytest.raises(AdapterSendError):
            await adapter.deliver(media_result())
    finally:
        await holder.__aexit__(None, None, None)
    assert session.sent == []
    # The unsubmitted reservation releases cleanly for the retry.
    reserved, _ = adapter.ledger.reserve(media_provenance(), "group:1", "x")
    assert reserved
    adapter.ledger.close()


async def started_fake(seam):
    """A healthy fake whose context carries the seam under test."""
    config = SimplexChatConfig("sx", chats=("group:1",), relay_prefix="")
    fake = FakeSimplexChatAdapter("sx", config)
    ctx, _ = context_with(attachments=seam)()
    await fake.start(ctx)
    return fake


async def test_fake_deliver_drives_the_seam_and_records_the_media_contract():
    seam = attachment_seam()
    seam.content.retain("evt-file", CONTENT_REF, b"%PDF-1.4")
    fake = await started_fake(seam)
    try:
        await fake.deliver(media_result())
    finally:
        await fake.stop()
    (record,) = fake.delivered_attachments
    assert record["content_ref"] == CONTENT_REF
    assert record["filename"] == "report.pdf"
    # The record carries the measured retained size the seam loaded, not
    # the sender-declared size the descriptor advertised.
    assert record["size_bytes"] == len(b"%PDF-1.4")


async def test_fake_deliver_content_unavailable_fails_permanent():
    seam = attachment_seam()
    seam.content.refuse(CONTENT_REF, "integrity_failed")
    fake = await started_fake(seam)
    with pytest.raises(AdapterPermanentError, match="integrity_failed"):
        await fake.deliver(media_result())
    # The failed handoff never recorded: a retry must not inflate the
    # delivered diagnostics with deliveries that did not happen.
    assert fake.delivered_attachments == []
    assert fake.diagnostics()["delivered"] == 0
    # A subsequent success records exactly once.
    seam.content.refusals.clear()
    seam.content.retain("evt-file", CONTENT_REF, b"%PDF-1.4")
    await fake.deliver(media_result())
    assert fake.diagnostics()["delivered"] == 1


async def test_fake_deliver_permit_contention_is_transient():
    seam = attachment_seam(max_concurrent=1, transfer_timeout_seconds=0.05)
    holder = seam.permits.acquire()
    await holder.__aenter__()
    fake = await started_fake(seam)
    try:
        with pytest.raises(AdapterSendError):
            await fake.deliver(media_result())
    finally:
        await holder.__aexit__(None, None, None)
    assert fake.delivered_attachments == []


async def test_fake_deliver_requires_the_runtime_policy():
    fake = await started_fake(None)
    with pytest.raises(AdapterPermanentError, match="policy_disabled"):
        await fake.deliver(media_result())
    assert fake.delivered_attachments == []


async def test_fake_deliver_refuses_unavailable_media():
    config = SimplexChatConfig("sx", chats=("group:1",), relay_prefix="")
    fake = FakeSimplexChatAdapter("sx", config)
    fake.state = "healthy"
    result = media_result(
        **{
            ATTACHMENT_PAYLOAD_KEY: {
                "kind": "file",
                "filename": "report.pdf",
                "unavailable_reason": "oversized",
            }
        }
    )
    with pytest.raises(AdapterPermanentError, match="oversized"):
        await fake.deliver(result)
    assert fake.delivered_attachments == []

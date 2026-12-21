"""Behavioral tests for the durable SimpleX attachment ingress path.

Drives ``SimplexChatAdapter`` through its live drain with the
``NativeSession`` boundary extended with the file-transfer operations: a
pinned ``receive_file`` acceptance and a bounded ``read_file`` spill. The
durable admission callable is a recorder; tests assert the
consumer-visible contract — which descriptor reached admission, whether
verified plaintext bytes were admitted alongside it, which decisions never
start a transfer, and which failures defer the record versus admit
descriptor-only.
"""

import asyncio
import time
from pathlib import Path

import pytest
from conftest import (
    NativeSession,
    attachment_seam,
    completed_file,
    context_with,
    file_complete_event,
    file_item,
    wait_until,
)
from medre.core.events.attachments import (
    attachment_descriptor_from_event_payload,
    declared_descriptor_from_event_payload,
)
from medre.core.ingress.types import InboundAttachmentContent

from medre.adapters.simplexchat.adapter import SimplexChatAdapter

PAYLOAD = b"attachment-plaintext"


def make_adapter(tmp_path, seam=None, session=None, **config_overrides):
    from medre.adapters.simplexchat.config import SimplexChatConfig

    prefix = tmp_path / "profile"
    prefix.with_name("profile_chat.db").touch()
    config = SimplexChatConfig(
        "sx",
        database_prefix=str(prefix),
        state_dir=str(tmp_path / "state"),
        chats=("group:1",),
        relay_prefix="",
        poll_interval_seconds=0.01,
        **config_overrides,
    )
    session = session if session is not None else NativeSession(config)
    ctx, _ = context_with(attachments=seam)()
    adapter = SimplexChatAdapter(config, session_factory=lambda _: session)
    return adapter, session, ctx


def seed_transfer(session, file_id=7, payload=PAYLOAD):
    session.pending_files[file_id] = payload


async def started(adapter, ctx):
    await adapter.start(ctx)
    assert adapter.task is not None


async def stopped(adapter):
    await adapter.stop()


def admitted_event(ctx):
    assert ctx.admit_inbound.await_count == 1
    args = ctx.admit_inbound.call_args
    return args.args[0], args.args[1], args.kwargs.get("attachment")


async def test_completed_transfer_admits_verified_plaintext_bytes(tmp_path):
    adapter, session, ctx = make_adapter(tmp_path, attachment_seam())
    at_rest = str(tmp_path / "state" / "attachments" / "rcv" / "20-7")
    session.files_by_path[at_rest] = PAYLOAD
    await started(adapter, ctx)
    try:
        session.incoming_event(file_complete_event(20, path=at_rest))
        await wait_until(lambda: ctx.admit_inbound.await_count == 1)
        event, provenance, attachment = admitted_event(ctx)
        assert event.event_kind == "message.file"
        assert provenance == "live"
        assert isinstance(attachment, InboundAttachmentContent)
        assert attachment.data == PAYLOAD
        assert attachment.declared_size == 64
        descriptor = declared_descriptor_from_event_payload(event.payload)
        assert descriptor.filename == "report.pdf"
        assert descriptor.size_bytes == 64
        # The worker read is bounded one byte past the policy cap.
        assert session.read_calls[0]["cap"] == 1024
        await wait_until(lambda: adapter.inbox.contains("group:1", 20))
        # File admissions are processed IDs, never created-message evidence.
        assert not adapter.inbox.created_seen("group:1", 20)
    finally:
        await stopped(adapter)


async def test_receive_scratch_cleanup_failure_keeps_the_admission(
    tmp_path, monkeypatch
):
    """A refused scratch deletion cannot strand an admitted record.

    Admission already succeeded when the at-rest copy is discarded, so a
    failed unlink must not skip the processed-ID write: the record would
    otherwise retry into the same failed unlink forever. The scratch file
    stays behind under the state directory and the refusal is counted.
    """
    adapter, session, ctx = make_adapter(tmp_path, attachment_seam())
    at_rest = Path(tmp_path / "state" / "attachments" / "rcv" / "22-7")
    await asyncio.to_thread(at_rest.parent.mkdir, parents=True, exist_ok=True)
    await asyncio.to_thread(at_rest.write_bytes, PAYLOAD)
    session.files_by_path[str(at_rest)] = PAYLOAD
    real_unlink = Path.unlink

    def refusing_unlink(self, missing_ok=False):
        if self == at_rest:
            raise PermissionError(1, "Operation not permitted", str(self))
        return real_unlink(self, missing_ok=missing_ok)

    await started(adapter, ctx)
    try:
        monkeypatch.setattr(Path, "unlink", refusing_unlink)
        session.incoming_event(file_complete_event(22, path=str(at_rest)))
        await wait_until(lambda: ctx.admit_inbound.await_count == 1)
        # The admitted record is consumed despite the failed cleanup: the
        # processed-ID write lands and the refusal never retries.
        await wait_until(lambda: adapter.inbox.contains("group:1", 22))
        assert adapter.inbound_scratch_cleanup_failures == 1
        assert await asyncio.to_thread(at_rest.exists)
    finally:
        monkeypatch.undo()
        await stopped(adapter)


async def test_spill_cleanup_failure_cannot_mask_the_fetch_outcome(
    tmp_path, monkeypatch
):
    """A refused spill deletion joins the reclaim set instead of raising.

    The spill removal runs in the fetch's finally, including on the
    deferral and oversized paths: an undeletable spill keeps being
    reclaimed through the drain's tracked passes rather than masking the
    outcome this fetch returned.
    """
    adapter, session, ctx = make_adapter(tmp_path, attachment_seam())
    at_rest = str(tmp_path / "state" / "attachments" / "rcv" / "23-7")
    Path(at_rest).parent.mkdir(parents=True, exist_ok=True)
    await asyncio.to_thread(Path(at_rest).write_bytes, b"z" * 2000)
    session.files_by_path[at_rest] = b"z" * 2000
    real_unlink = Path.unlink
    spill_seen: list[Path] = []

    def refusing_unlink(self, missing_ok=False):
        if self.parent.name == "spill":
            spill_seen.append(self)
            raise PermissionError(1, "Operation not permitted", str(self))
        return real_unlink(self, missing_ok=missing_ok)

    await started(adapter, ctx)
    try:
        monkeypatch.setattr(Path, "unlink", refusing_unlink)
        session.incoming_event(file_complete_event(23, path=at_rest))
        await wait_until(lambda: ctx.admit_inbound.await_count == 1)
        event, _, attachment = admitted_event(ctx)
        descriptor = attachment_descriptor_from_event_payload(event.payload)
        assert descriptor.unavailable_reason == "oversized"
        assert attachment is None
        assert spill_seen, "the spill removal was attempted"
        assert adapter._spill_reclaims, "the refused spill stays tracked"
    finally:
        monkeypatch.undo()
        await stopped(adapter)


async def test_invitation_within_budget_accepts_then_reads(tmp_path):
    adapter, session, ctx = make_adapter(tmp_path, attachment_seam())
    seed_transfer(session)
    await started(adapter, ctx)
    try:
        session.incoming(file_item(21))
        await wait_until(lambda: bool(session.receive_calls))
        (call,) = session.receive_calls
        assert call["file_id"] == 7
        destination = call["destination"]
        assert str(destination).startswith(str(tmp_path / "state"))
        # The invitation itself never admits; the completed transfer does.
        session.incoming_event(file_complete_event(21, path=destination))
        await wait_until(lambda: ctx.admit_inbound.await_count == 1)
        event, _, attachment = admitted_event(ctx)
        assert attachment is not None and attachment.data == PAYLOAD
        assert event.source_native_ref.native_message_id.endswith("item:21")
        # The at-rest scratch copy is discarded once core owns the bytes.
        await wait_until(lambda: not Path(destination).exists())
    finally:
        await stopped(adapter)


@pytest.mark.parametrize(
    "max_attachment_bytes,reason",
    [(None, "policy_disabled"), (8, "oversized")],
)
async def test_refused_invitation_admits_once_and_records_the_item(
    tmp_path, max_attachment_bytes, reason
):
    """Policy-refused invitations consume their item id exactly once.

    Disabled and oversized invitations admit a descriptor-only file event,
    so the consumed ID must enter the inbox ledger after durable admission:
    a redelivered invitation must not admit a second event, and a restart
    must not replay the consumed row.
    """
    root = tmp_path / reason
    root.mkdir()
    seam = (
        None
        if max_attachment_bytes is None
        else attachment_seam(max_attachment_bytes=max_attachment_bytes)
    )
    adapter, session, ctx = make_adapter(root, seam)
    await started(adapter, ctx)
    try:
        session.incoming(file_item(22))
        await wait_until(lambda: ctx.admit_inbound.await_count == 1)
        event, _, attachment = admitted_event(ctx)
        assert attachment is None
        descriptor = attachment_descriptor_from_event_payload(event.payload)
        assert descriptor.unavailable_reason == reason
        assert adapter.inbox.contains("group:1", 22)
        # A redelivered invitation row is already consumed.
        session.incoming(file_item(22))
        await wait_until(lambda: not session.events)
        assert ctx.admit_inbound.await_count == 1
    finally:
        await stopped(adapter)


async def test_invitation_over_budget_admits_oversized_descriptor_only(tmp_path):
    adapter, session, ctx = make_adapter(
        tmp_path, attachment_seam(max_attachment_bytes=8)
    )
    await started(adapter, ctx)
    try:
        session.incoming(file_item(22))
        await wait_until(lambda: ctx.admit_inbound.await_count == 1)
        event, _, attachment = admitted_event(ctx)
        assert attachment is None
        descriptor = attachment_descriptor_from_event_payload(event.payload)
        assert descriptor.unavailable_reason == "oversized"
        assert session.receive_calls == []
    finally:
        await stopped(adapter)


async def test_invitation_without_seam_admits_policy_disabled(tmp_path):
    adapter, session, ctx = make_adapter(tmp_path, seam=None)
    await started(adapter, ctx)
    try:
        session.incoming(file_item(23))
        await wait_until(lambda: ctx.admit_inbound.await_count == 1)
        event, _, attachment = admitted_event(ctx)
        assert attachment is None
        descriptor = attachment_descriptor_from_event_payload(event.payload)
        assert descriptor.unavailable_reason == "policy_disabled"
    finally:
        await stopped(adapter)


async def test_recovered_invitations_never_admit_or_transfer(tmp_path):
    adapter, session, ctx = make_adapter(tmp_path, attachment_seam())
    seed_transfer(session)
    await started(adapter, ctx)
    await stopped(adapter)
    # A pending invitation discovered after an established checkpoint is
    # recovery, not first use: it never admits and never triggers a
    # transfer, so a later completed transfer admits cleanly.
    session.rows = [file_item(24)]
    session.started = False  # a fresh native process
    resumed, _, resumed_ctx = make_adapter(tmp_path, attachment_seam(), session)
    await started(resumed, resumed_ctx)
    try:
        assert session.receive_calls == []
        assert resumed_ctx.admit_inbound.await_count == 0
    finally:
        await stopped(resumed)


async def test_recovered_in_flight_transfer_stays_unsealed_until_completion(
    tmp_path,
):
    adapter, session, ctx = make_adapter(tmp_path, attachment_seam())
    await started(adapter, ctx)
    await stopped(adapter)
    # A restart mid-transfer: history carries the created row still
    # transferring, neither an invitation nor a completed decode.
    session.rows = [file_item(24, status="rcvTransfer")]
    session.started = False  # a fresh native process
    resumed, _, resumed_ctx = make_adapter(tmp_path, attachment_seam(), session)
    await started(resumed, resumed_ctx)
    try:
        # The unfinished row neither admits nor consumes its ID: the later
        # completion must still pass the contains guard.
        assert resumed_ctx.admit_inbound.await_count == 0
        assert not resumed.inbox.contains("group:1", 24)
        # The transfer lands live right after recovery and admits.
        at_rest = str(tmp_path / "state" / "attachments" / "rcv" / "24-7")
        session.files_by_path[at_rest] = PAYLOAD
        session.incoming(completed_file(24, path=at_rest))
        await wait_until(lambda: resumed_ctx.admit_inbound.await_count == 1)
        event, provenance, attachment = admitted_event(resumed_ctx)
        assert provenance == "live"
        assert attachment is not None and attachment.data == PAYLOAD
    finally:
        await stopped(resumed)


async def test_recovered_completed_transfers_admit_bytes(tmp_path):
    adapter, session, ctx = make_adapter(tmp_path, attachment_seam())
    await started(adapter, ctx)
    await stopped(adapter)
    # A completed transfer discovered after an established checkpoint
    # re-reads its at-rest bytes during recovery replay.
    at_rest = str(tmp_path / "state" / "attachments" / "rcv" / "25-7")
    session.files_by_path[at_rest] = PAYLOAD
    session.rows = [completed_file(25, path=at_rest)]
    session.started = False  # a fresh native process
    resumed, _, resumed_ctx = make_adapter(tmp_path, attachment_seam(), session)
    await started(resumed, resumed_ctx)
    try:
        await wait_until(lambda: resumed_ctx.admit_inbound.await_count == 1)
        event, provenance, attachment = admitted_event(resumed_ctx)
        assert provenance == "recovered"
        assert attachment is not None and attachment.data == PAYLOAD
    finally:
        await stopped(resumed)


async def test_read_failure_exhausts_into_fetch_exhausted(tmp_path):
    adapter, session, ctx = make_adapter(tmp_path, attachment_seam())
    seed_transfer(session)
    session.fail_read = True
    at_rest = tmp_path / "state" / "attachments" / "rcv" / "26-7"
    at_rest.parent.mkdir(parents=True, exist_ok=True)
    at_rest.write_bytes(PAYLOAD)
    await started(adapter, ctx)
    try:
        session.incoming_event(file_complete_event(26, path=str(at_rest)))
        await wait_until(lambda: ctx.admit_inbound.await_count == 1)
        event, _, attachment = admitted_event(ctx)
        assert attachment is None
        descriptor = attachment_descriptor_from_event_payload(event.payload)
        assert descriptor.unavailable_reason == "fetch_exhausted"
        # The exhausted admission consumes the record, so the at-rest
        # receive scratch dies with it instead of leaking.
        await wait_until(lambda: not at_rest.exists())
    finally:
        await stopped(adapter)


async def test_missing_at_rest_source_terminates_permanently(tmp_path):
    adapter, session, ctx = make_adapter(tmp_path, attachment_seam())
    await started(adapter, ctx)
    try:
        session.incoming_event(
            file_complete_event(
                31, path=str(tmp_path / "state" / "attachments" / "rcv" / "31-7")
            )
        )
        await wait_until(lambda: ctx.admit_inbound.await_count == 1)
        event, _, attachment = admitted_event(ctx)
        assert attachment is None
        descriptor = attachment_descriptor_from_event_payload(event.payload)
        assert descriptor.unavailable_reason == "content_missing"
        # Gone at source is terminal: one admission, no retry churn.
        assert ctx.admit_inbound.await_count == 1
    finally:
        await stopped(adapter)


async def test_lying_declared_size_admits_oversized_from_the_capped_read(tmp_path):
    adapter, session, ctx = make_adapter(tmp_path, attachment_seam())
    at_rest = str(tmp_path / "state" / "attachments" / "rcv" / "32-7")
    # Seed the at-rest copy itself: a removal check against a file that
    # never existed proves nothing.
    Path(at_rest).parent.mkdir(parents=True, exist_ok=True)
    await asyncio.to_thread(Path(at_rest).write_bytes, b"z" * 2000)
    session.files_by_path[at_rest] = b"z" * 2000
    await started(adapter, ctx)
    try:
        # The seeded at-rest copy must exist before the completion is
        # queued: the yield lets the adapter admit and delete the scratch
        # before this probe runs, so the existence check belongs here.
        assert await asyncio.to_thread(Path(at_rest).exists)
        session.incoming_event(file_complete_event(32, path=at_rest))
        await wait_until(lambda: ctx.admit_inbound.await_count == 1)
        event, _, attachment = admitted_event(ctx)
        assert attachment is None
        descriptor = attachment_descriptor_from_event_payload(event.payload)
        assert descriptor.unavailable_reason == "oversized"
        assert session.read_calls[0]["cap"] == 1024
        # The oversized admission consumes the record; the at-rest copy
        # does not outlive it.
        await wait_until(lambda: not Path(at_rest).exists())
    finally:
        await stopped(adapter)


async def test_outside_scratch_source_admits_without_deletion(tmp_path):
    """An at-rest source outside the receive scratch is never deleted.

    Retained history re-reads rows accepted by other means — a profile
    the operator opened in the official client — and those rows carry
    whatever at-rest path that client recorded. The admission proceeds
    (descriptor and bytes are the adapter's business), but the unlink is
    reserved for sources the adapter's own ``_transfer_destination``
    created: a Downloads file is someone else's file on disk.
    """
    adapter, session, ctx = make_adapter(tmp_path, attachment_seam())
    outside = tmp_path / "downloads" / "report.pdf"
    outside.parent.mkdir(parents=True, exist_ok=True)
    outside.write_bytes(PAYLOAD)
    session.files_by_path[str(outside)] = PAYLOAD
    await started(adapter, ctx)
    try:
        session.incoming_event(file_complete_event(34, path=str(outside)))
        await wait_until(lambda: ctx.admit_inbound.await_count == 1)
        _, _, attachment = admitted_event(ctx)
        assert attachment is not None and attachment.data == PAYLOAD
        # The foreign source survives the consumed record.
        await wait_until(lambda: adapter.inbound_attachment_retained >= 1)
        assert outside.exists()
    finally:
        await stopped(adapter)


async def test_lying_encrypted_source_admits_oversized_without_a_read(tmp_path):
    """A completed encrypted source bigger than its declaration never decrypts.

    The worker measures the at-rest size before the SDK helper's
    whole-decrypt: CryptoFile's at-rest size is the plaintext plus
    exactly its trailing auth tag, so a 64-byte declaration riding a
    multi-kilobyte source reports the bound, the existing oversize
    verdict consumes the record, and no full plaintext ever allocates.
    """
    adapter, session, ctx = make_adapter(tmp_path, attachment_seam())
    at_rest = tmp_path / "state" / "attachments" / "rcv" / "35-7"
    at_rest.parent.mkdir(parents=True, exist_ok=True)
    at_rest.write_bytes(b"?" * (4 * 1024))  # plaintext 4080 > cap 1024
    session.files_by_path[str(at_rest)] = b"?" * (4 * 1024)
    crypto = {"fileKey": "AQ==", "fileNonce": "Bg=="}
    await started(adapter, ctx)
    try:
        session.incoming_event(
            file_complete_event(35, path=str(at_rest), crypto=crypto)
        )
        await wait_until(lambda: ctx.admit_inbound.await_count == 1)
        event, _, attachment = admitted_event(ctx)
        assert attachment is None
        descriptor = attachment_descriptor_from_event_payload(event.payload)
        assert descriptor.unavailable_reason == "oversized"
        # The read call carried the crypto scope, and the oversized
        # admission consumed the record: the at-rest copy does not
        # outlive it.
        assert session.read_calls[0]["file_key"] == "AQ=="
        await wait_until(lambda: not at_rest.exists())
    finally:
        await stopped(adapter)


async def test_deferred_read_refuses_the_poll_without_stopping_the_owner(tmp_path):
    """One slow attachment read degrades the drain instead of stopping it.

    A contained read whose deadline expired keeps the worker's serial
    loop busy until its late reply lands, and the session refuses
    non-contained polls meanwhile. The drain must not answer that
    refusal by stopping the owner: it stays degraded, and the next cycle
    after the reply retires the read resumes the bounded retry path.
    """
    adapter, session, ctx = make_adapter(tmp_path, attachment_seam())
    at_rest = str(tmp_path / "state" / "attachments" / "rcv" / "36-7")
    session.files_by_path[at_rest] = PAYLOAD
    await started(adapter, ctx)
    try:
        session.late_awaits.add("0" * 32)
        session.incoming_event(file_complete_event(36, path=at_rest))
        await asyncio.wait_for(session.late_poll_refused.wait(), 1)
        await wait_until(lambda: adapter.state == "degraded")
        assert not session.closed  # the owner survived the refused polls
        # The late reply retires the read; the queued record admits.
        session.late_awaits.clear()
        await wait_until(lambda: ctx.admit_inbound.await_count == 1)
        _, _, attachment = admitted_event(ctx)
        assert attachment is not None and attachment.data == PAYLOAD
    finally:
        await stopped(adapter)


async def test_late_read_that_never_retires_stops_the_owner_after_a_grace(tmp_path):
    """A contained read whose reply never lands stops the owner eventually.

    The refused polls would otherwise pin the drain degraded forever: a
    late reply that never retires queues nothing and nothing recovers
    it. The drain degrades through a grace sized from the configured
    command and transfer timeouts, then takes the failed path so restart
    discovery recovers the records the stuck poll never admitted.
    """
    adapter, session, ctx = make_adapter(
        tmp_path,
        attachment_seam(transfer_timeout_seconds=0.05),
        command_timeout_seconds=0.1,
    )
    await started(adapter, ctx)
    try:
        session.late_awaits.add("0" * 32)
        await wait_until(lambda: adapter.state == "degraded")
        # Within the grace, refused polls degrade without stopping the owner.
        assert not session.closed
        await wait_until(lambda: adapter.state == "failed")
        assert session.closed
    finally:
        await stopped(adapter)


async def test_abandoned_read_reclaims_a_late_spill(tmp_path):
    """A spill the late worker writes after its caller timed out is removed.

    The caller unlinks the spill path when the contained read fails, but
    the worker may still be inside the read and writes the spill before
    its late reply. The drain keeps the abandoned path tracked through
    the refused poll, then reclaims the late write once the reply retires
    the read — before the retried record admits.
    """
    adapter, session, ctx = make_adapter(tmp_path, attachment_seam())
    session.fail_read_with_late_spill = True
    await started(adapter, ctx)
    try:
        at_rest = tmp_path / "state" / "attachments" / "rcv" / "37-7"
        at_rest.parent.mkdir(parents=True, exist_ok=True)
        at_rest.write_bytes(PAYLOAD)
        session.files_by_path[str(at_rest)] = PAYLOAD
        admitted = asyncio.Event()

        async def admit(*args, **kwargs):
            admitted.set()

        ctx.admit_inbound.side_effect = admit
        session.incoming_event(file_complete_event(37, path=str(at_rest)))
        await asyncio.wait_for(session.late_spill_started.wait(), 1)
        await asyncio.wait_for(session.late_poll_refused.wait(), 1)
        await wait_until(lambda: adapter.state == "degraded")
        (spill,) = session.late_spill_targets
        # The caller's own cleanup ran, the drain has kept the path
        # tracked through a refused poll, and the worker's late write is
        # still parked behind the release barrier.
        assert not await asyncio.to_thread(Path(spill).exists)
        assert session.late_awaits
        session.late_spill_release.set()
        await asyncio.wait_for(session.late_spill_written.wait(), 1)
        # The retired late write is reclaimed, then the retried record
        # reads and admits its verified bytes.
        await asyncio.wait_for(admitted.wait(), 1)
        assert session.late_spill_writes == [spill]
        assert not await asyncio.to_thread(Path(spill).exists)
        spill_dir = tmp_path / "state" / "attachments" / "spill"
        assert not await asyncio.to_thread(lambda: any(spill_dir.iterdir()))
        _, _, attachment = admitted_event(ctx)
        assert attachment is not None and attachment.data == PAYLOAD
    finally:
        await stopped(adapter)


async def test_spill_reclaim_reports_the_paths_it_could_not_remove(
    tmp_path, monkeypatch
):
    """Failed reclamation stays reported instead of dropped.

    One unremovable path must not stop event draining, so per-entry
    failures stay local: the reclaim pass returns the paths it could not
    remove and the cycle keeps them tracked for its next pass instead of
    clearing the tracking set.
    """
    adapter, _, _ = make_adapter(tmp_path, attachment_seam())
    removable = tmp_path / "spill-a"
    stubborn = tmp_path / "spill-b"
    removable.write_bytes(b"x")
    stubborn.write_bytes(b"x")
    real_unlink = Path.unlink

    def refuse_one(self, missing_ok=False):
        if self == stubborn:
            raise OSError(30, "read-only file system")
        return real_unlink(self, missing_ok=missing_ok)

    monkeypatch.setattr(Path, "unlink", refuse_one)
    adapter._spill_reclaims = {str(removable), str(stubborn)}
    failed = await asyncio.to_thread(adapter._unlink_spills)
    assert failed == {str(stubborn)}
    assert not await asyncio.to_thread(removable.exists)
    assert await asyncio.to_thread(stubborn.exists)


async def test_cancelled_read_reclaims_a_late_spill_at_stop(tmp_path):
    """A cancelled contained read's late spill is reclaimed at stop.

    Cancelling the drain leaves the worker's contained read running: the
    cancellation joins the spill path to the reclaim set even though the
    worker has not written it yet. The stop path is the last owner of the
    tracking set — once the session stopped, the worker is reaped and
    every late write has landed, so one final reclaim pass removes the
    spill the drain never got to.
    """
    adapter, session, ctx = make_adapter(tmp_path, attachment_seam())
    session.stall_read = True
    await started(adapter, ctx)
    try:
        at_rest = tmp_path / "state" / "attachments" / "rcv" / "37-7"
        at_rest.parent.mkdir(parents=True, exist_ok=True)
        at_rest.write_bytes(PAYLOAD)
        session.files_by_path[str(at_rest)] = PAYLOAD
        session.incoming_event(file_complete_event(37, path=str(at_rest)))
        await asyncio.wait_for(session.stall_read_started.wait(), 1)
        adapter.task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.gather(adapter.task)
        assert adapter._spill_reclaims
        session.stall_read_release.set()
        await asyncio.wait_for(session.stall_spill_written.wait(), 1)
        (spill,) = session.stall_spill_writes
        assert await asyncio.to_thread(Path(spill).exists)
        await stopped(adapter)
        assert not await asyncio.to_thread(Path(spill).exists)
    finally:
        await stopped(adapter)


async def test_tracked_spill_survives_narrowing_while_its_writer_runs(tmp_path):
    """A spill whose writer has not stopped stays tracked for later passes.

    The outer transfer timeout can fire before the contained deadline
    retires the read, while the session's late awaits are still empty:
    a narrowing pass that ran then would unlink the not-yet-written
    spill and drop the path from tracking, stranding the late plaintext
    write. Narrowing waits for the writer to stop and, when it does,
    reclaims the landed write and narrows the tracking to failures.
    """
    adapter, session, ctx = make_adapter(tmp_path, attachment_seam())
    spill = tmp_path / "state" / "attachments" / "spill" / "late"
    read_task: asyncio.Future[None] = asyncio.get_running_loop().create_future()
    adapter._track_spill_writer(read_task, spill)
    try:
        await adapter._narrow_spill_reclaims(session)
        assert adapter._spill_reclaims == {str(spill)}
        read_task.set_result(None)
        # The completion callback that unregisters the writer runs on the
        # next loop turn.
        await asyncio.sleep(0)
        await adapter._narrow_spill_reclaims(session)
        assert adapter._spill_reclaims == set()
    finally:
        if not read_task.done():
            read_task.set_result(None)


async def test_inbound_deadline_keeps_the_permit_until_the_read_stops(tmp_path):
    """A stalled contained read past the deadline still counts against the cap.

    The deadline cancels the waiter, not the read: the worker stays
    inside the native read, so the held permit joins a reaper that
    releases it only once the actual read stops and a replacement
    transfer cannot start in its place.
    """
    from medre.core.ingress.content import AttachmentTransferPermitTimeoutError

    seam = attachment_seam(transfer_timeout_seconds=0.05)
    adapter, session, ctx = make_adapter(tmp_path, seam)
    session.stall_read = True
    await started(adapter, ctx)
    try:
        at_rest = tmp_path / "state" / "attachments" / "rcv" / "37-7"
        at_rest.parent.mkdir(parents=True, exist_ok=True)
        at_rest.write_bytes(PAYLOAD)
        session.files_by_path[str(at_rest)] = PAYLOAD
        session.incoming_event(file_complete_event(37, path=str(at_rest)))
        await asyncio.wait_for(session.stall_read_started.wait(), 1)
        await wait_until(lambda: adapter.inbound_attachment_deferred == 1)
        # The timed-out read stays tracked as an active spill writer, so
        # a narrowing pass cannot drop its spill from tracking while the
        # late write can still land.
        assert adapter._active_spill_reads
        # The permit stays held while the stalled read runs: no
        # replacement transfer can start in its place.
        with pytest.raises(AttachmentTransferPermitTimeoutError):
            async with seam.permits.acquire():
                pass
        session.stall_read_release.set()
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
        await stopped(adapter)


async def test_native_read_permit_releases_after_the_late_awaits_retire():
    """The native reaper holds the permit while a retired read may run.

    A contained deadline retires the call while the worker can still be
    executing the read: the reaper releases the permit only once the
    session's late awaits retire, so the cap keeps counting a read that
    is still executing. A confirmed-dead worker releases immediately.
    """
    from types import SimpleNamespace

    from medre.core.ingress.content import AttachmentTransferPermitTimeoutError

    from medre.adapters.simplexchat.adapter import _release_after_native_read

    seam = attachment_seam(transfer_timeout_seconds=0.05)
    session = SimpleNamespace(
        late_awaits={"stalled"}, failed=False, process=None, wake=asyncio.Event()
    )
    read_task: asyncio.Future[None] = asyncio.get_running_loop().create_future()
    permit_cm = seam.permits.acquire()
    await permit_cm.__aenter__()
    reaper = asyncio.ensure_future(
        _release_after_native_read(read_task, permit_cm, session)
    )
    try:
        # A read whose containment already retired still occupies the cap.
        with pytest.raises(AttachmentTransferPermitTimeoutError):
            async with seam.permits.acquire():
                pass
        session.late_awaits.clear()
        read_task.set_result(None)
        await asyncio.wait_for(reaper, 2)
        async with seam.permits.acquire():
            pass
    finally:
        session.late_awaits.clear()
        if not read_task.done():
            read_task.set_result(None)
        await asyncio.wait_for(reaper, 2)

    # The retirement wait is independent of read completion: a finished
    # read whose late await has not retired yet still holds the permit,
    # and only the await's retirement releases it.
    done: asyncio.Future[None] = asyncio.get_running_loop().create_future()
    done.set_result(None)
    lingering = SimpleNamespace(
        late_awaits={"late"}, failed=False, process=None, wake=asyncio.Event()
    )
    seam_mid = attachment_seam(transfer_timeout_seconds=0.05)
    permit_cm_mid = seam_mid.permits.acquire()
    await permit_cm_mid.__aenter__()
    reaper_mid = asyncio.ensure_future(
        _release_after_native_read(done, permit_cm_mid, lingering)
    )
    try:
        with pytest.raises(AttachmentTransferPermitTimeoutError):
            async with seam_mid.permits.acquire():
                pass
        lingering.late_awaits.clear()
        await asyncio.wait_for(reaper_mid, 2)
        async with seam_mid.permits.acquire():
            pass
    finally:
        lingering.late_awaits.clear()
        await asyncio.wait_for(reaper_mid, 2)

    # A confirmed-dead worker releases without waiting for retirement.
    dead = SimpleNamespace(
        late_awaits={"stuck"}, failed=True, process=None, wake=asyncio.Event()
    )
    seam2 = attachment_seam(transfer_timeout_seconds=0.05)
    finished: asyncio.Future[None] = asyncio.get_running_loop().create_future()
    finished.set_result(None)
    permit_cm2 = seam2.permits.acquire()
    await permit_cm2.__aenter__()
    reaper2 = asyncio.ensure_future(
        _release_after_native_read(finished, permit_cm2, dead)
    )
    await asyncio.wait_for(reaper2, 2)
    async with seam2.permits.acquire():
        pass


async def test_inbound_cancellation_keeps_the_read_permit(tmp_path):
    """A cancelled contained read hands its permit to the reaper too.

    Cancelling the fetch unwinds the waiter while the worker's contained
    read keeps running: the permit must keep counting until the actual
    read stops, exactly like a deadline, and then the cancellation
    propagates.
    """
    from medre.core.ingress.content import AttachmentTransferPermitTimeoutError

    seam = attachment_seam(transfer_timeout_seconds=5.0)
    adapter, session, ctx = make_adapter(tmp_path, seam)
    session.stall_read = True
    await started(adapter, ctx)
    try:
        at_rest = tmp_path / "state" / "attachments" / "rcv" / "37-7"
        at_rest.parent.mkdir(parents=True, exist_ok=True)
        at_rest.write_bytes(PAYLOAD)
        session.files_by_path[str(at_rest)] = PAYLOAD
        session.incoming_event(file_complete_event(37, path=str(at_rest)))
        await asyncio.wait_for(session.stall_read_started.wait(), 1)
        adapter.task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.gather(adapter.task)
        with pytest.raises(AttachmentTransferPermitTimeoutError):
            async with seam.permits.acquire():
                pass
        session.stall_read_release.set()
        deadline = time.monotonic() + 5.0
        while True:
            try:
                async with seam.permits.acquire():
                    break
            except AttachmentTransferPermitTimeoutError:
                assert time.monotonic() < deadline, "permit leaked after cancel"
                await asyncio.sleep(0.05)
    finally:
        await stopped(adapter)


async def test_hidden_member_invitation_never_requests_the_transfer(tmp_path):
    """A member this profile does not render can never admit the completed
    transfer: the invitation must not create receive scratch its completion
    pass would never clean, so the receipt decision runs the codec's
    eligibility gates first."""
    adapter, session, ctx = make_adapter(tmp_path, attachment_seam())
    seed_transfer(session)
    await started(adapter, ctx)
    try:
        row = file_item(41)
        row["chatDir"]["groupMember"]["memberSettings"] = {"showMessages": False}
        session.incoming(row)
        await wait_until(lambda: not session.events)
        assert session.receive_calls == []
        assert ctx.admit_inbound.await_count == 0
    finally:
        await stopped(adapter)


@pytest.mark.parametrize("mode", ["session", "failed"])
async def test_transfer_acceptance_failure_stays_retryable_then_drops(tmp_path, mode):
    """A failed acceptance retries through the shared bound, then drops.

    The worker reports the native acceptance erroring as the typed
    ``failed`` outcome instead of raising, so both the transport-level
    failure and the typed outcome take the same bounded deferral path;
    only a sender cancellation is terminal on arrival.
    """
    adapter, session, ctx = make_adapter(tmp_path, attachment_seam())
    if mode == "session":
        session.fail_receive = True
    else:
        session.failed_receive = True
    await started(adapter, ctx)
    try:
        session.incoming(file_item(27))
        await wait_until(lambda: adapter.inbound_attachment_deferred >= 1)
        assert ctx.admit_inbound.await_count == 0
        # The deferral bound eventually exhausts into the descriptor drop.
        await wait_until(lambda: adapter.inbound_attachment_unavailable >= 1)
        assert ctx.admit_inbound.await_count == 0
    finally:
        await stopped(adapter)


async def test_sender_cancellation_drops_the_invitation_immediately(tmp_path):
    adapter, session, ctx = make_adapter(tmp_path, attachment_seam())
    session.cancelled_receive = True
    await started(adapter, ctx)
    try:
        session.incoming(file_item(27))
        await wait_until(lambda: adapter.inbound_attachment_unavailable >= 1)
        assert ctx.admit_inbound.await_count == 0
        # Terminal on arrival: no deferral churn preceded the drop.
        assert adapter.inbound_attachment_deferred == 0
    finally:
        await stopped(adapter)


async def test_permit_contention_defers_then_exhausts(tmp_path):
    seam = attachment_seam(max_concurrent=1, transfer_timeout_seconds=0.05)
    adapter, session, ctx = make_adapter(tmp_path, seam)
    at_rest_path = tmp_path / "state" / "attachments" / "rcv" / "28-7"
    at_rest_path.parent.mkdir(parents=True, exist_ok=True)
    at_rest_path.write_bytes(PAYLOAD)
    at_rest = str(at_rest_path)
    session.files_by_path[at_rest] = PAYLOAD
    holder = seam.permits.acquire()
    await holder.__aenter__()
    await started(adapter, ctx)
    try:
        session.incoming_event(file_complete_event(28, path=at_rest))
        await wait_until(lambda: adapter.inbound_attachment_deferred >= 1)
        assert ctx.admit_inbound.await_count == 0
        # A deferral keeps the at-rest copy for the retrying record.
        assert at_rest_path.exists()
        await holder.__aexit__(None, None, None)
        await wait_until(lambda: ctx.admit_inbound.await_count == 1)
        _, _, attachment = admitted_event(ctx)
        assert attachment is not None and attachment.data == PAYLOAD
        # The retained admission consumed the record; scratch dies with it.
        await wait_until(lambda: not at_rest_path.exists())
    finally:
        await stopped(adapter)


async def test_declared_size_mismatch_flows_to_admission(tmp_path):
    adapter, session, ctx = make_adapter(tmp_path, attachment_seam())
    at_rest = str(tmp_path / "state" / "attachments" / "rcv" / "29-7")
    session.files_by_path[at_rest] = b"12345"
    await started(adapter, ctx)
    try:
        session.incoming_event(file_complete_event(29, path=at_rest))
        await wait_until(lambda: ctx.admit_inbound.await_count == 1)
        _, _, attachment = admitted_event(ctx)
        assert attachment.data == b"12345"
        assert attachment.declared_size == 64
    finally:
        await stopped(adapter)


async def test_policy_disabled_completed_transfer_discards_its_scratch(tmp_path):
    adapter, session, ctx = make_adapter(tmp_path, seam=None)
    at_rest = tmp_path / "state" / "attachments" / "rcv" / "33-7"
    at_rest.parent.mkdir(parents=True, exist_ok=True)
    at_rest.write_bytes(PAYLOAD)
    await started(adapter, ctx)
    try:
        session.incoming_event(file_complete_event(33, path=str(at_rest)))
        await wait_until(lambda: ctx.admit_inbound.await_count == 1)
        event, _, attachment = admitted_event(ctx)
        assert attachment is None
        descriptor = attachment_descriptor_from_event_payload(event.payload)
        assert descriptor.unavailable_reason == "policy_disabled"
        # The descriptor-only admission consumes the record; the at-rest
        # copy the runtime will never read does not outlive it.
        await wait_until(lambda: not at_rest.exists())
    finally:
        await stopped(adapter)


async def test_failed_admission_keeps_scratch_and_writes_no_record(tmp_path):
    """A failed attachment admission stays retryable with its source intact.

    The at-rest receive scratch is discarded only after durable admission,
    and no processed ID is written before it: a storage failure keeps the
    resumable file and leaves the same canonical event retryable, which
    then discards the scratch after the successful admission.
    """
    adapter, session, ctx = make_adapter(tmp_path, attachment_seam())
    at_rest = tmp_path / "state" / "attachments" / "rcv" / "38-7"
    at_rest.parent.mkdir(parents=True, exist_ok=True)
    at_rest.write_bytes(PAYLOAD)
    session.files_by_path[str(at_rest)] = PAYLOAD
    await started(adapter, ctx)
    try:
        ctx.admit_inbound.side_effect = RuntimeError("storage unavailable")
        session.incoming_event(file_complete_event(38, path=str(at_rest)))
        await wait_until(lambda: adapter.admission_failures >= 1)
        assert not adapter.inbox.contains("group:1", 38)
        assert at_rest.exists()
        ctx.admit_inbound.side_effect = None
        await wait_until(lambda: ctx.admit_inbound.await_count == 2)
        first = ctx.admit_inbound.await_args_list[0]
        second = ctx.admit_inbound.await_args_list[1]
        assert second.args[0].event_id == first.args[0].event_id
        assert second.kwargs["attachment"].data == PAYLOAD
        await wait_until(lambda: adapter.inbox.contains("group:1", 38))
        await wait_until(lambda: not at_rest.exists())
    finally:
        await stopped(adapter)


async def test_transfer_counters_surface_in_diagnostics(tmp_path):
    adapter, session, ctx = make_adapter(
        tmp_path, attachment_seam(max_attachment_bytes=8)
    )
    await started(adapter, ctx)
    try:
        session.incoming(file_item(30))
        await wait_until(lambda: ctx.admit_inbound.await_count == 1)
        diagnostics = adapter.diagnostics()
        assert diagnostics["inbound_attachment_retained"] == 0
        assert diagnostics["inbound_attachment_unavailable"] == 1
    finally:
        await stopped(adapter)

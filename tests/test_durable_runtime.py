import asyncio
import json
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace

import pytest
from conftest import (
    UPDATED_AT,
    NativeSession,
    attempt,
    deleted_item,
    edited_item,
    item,
    rendered,
    version,
    wait_until,
)
from medre.core.contracts.adapter import AdapterPermanentError

from medre.adapters.simplexchat.adapter import SimplexChatAdapter
from medre.adapters.simplexchat.session import SessionError
from medre.adapters.simplexchat.state import InboxLedger, ProfileLease


def test_exclusive_profile_namespace_survives_ownership_release(config):
    first = ProfileLease(config.database_prefix)
    namespace = first.namespace
    with pytest.raises(RuntimeError, match="owned"):
        ProfileLease(config.database_prefix)
    first.close()
    second = ProfileLease(config.database_prefix)
    assert second.namespace == namespace
    second.close()


async def test_baseline_scans_every_page_and_handles_nonmonotonic_native_ids(
    config, context
):
    ctx, checkpoints = context
    # Native timestamp order deliberately puts the largest ID outside the
    # latest page: it represents a late/backdated group message.
    rows = [item(500)] + [item(n) for n in range(1, 140)]
    session = NativeSession(config, rows)
    adapter = SimplexChatAdapter(config, session_factory=lambda _: session)
    await adapter.start(ctx)
    try:
        assert not ctx.admit_inbound.called
        assert checkpoints["simplexchat:1:group:1"].cursor == "initialized"
        assert len([call for call in session.calls if call[0] == "history"]) == 3
        session.incoming(item(501))
        await wait_until(lambda: ctx.admit_inbound.await_count == 1)
        assert ctx.admit_inbound.call_args.args[1] == "live"
        session.incoming(item(501))
        await wait_until(lambda: not session.events)
        assert ctx.admit_inbound.await_count == 1
    finally:
        await adapter.stop()


async def test_missing_history_anchor_recovers_with_a_bounded_rescan(config, context):
    """A hard-deleted page anchor cannot abort startup or lose recovery.

    The store fails a `before` anchor whose row a hard deletion removed
    between the discovery read and the replay re-read; the typed outcome
    carries the newest page and the replay walks older pages from it with
    retained-ID and revision dedup, stopping at the first page the
    discovery pass would not have scheduled.
    """
    ctx, _ = context
    # Baseline over a two-page history whose older page carries an edit.
    rows = [item(n) for n in range(1, 130)]
    rows[29] = edited_item(30)
    first = SimplexChatAdapter(
        config, session_factory=lambda _: NativeSession(config, rows)
    )
    await first.start(ctx)
    try:
        assert first.inbox.mutation_seen("group:1", 30, "edited:v30")
    finally:
        await first.stop()
    # Offline: a created row lands inside the older page and another at
    # the newest edge; the older page's anchor is hard-deleted between
    # the discovery read and the replay re-read.
    rows.insert(40, item(200))
    rows.append(item(140))
    anchor = rows[-64]["meta"]["itemId"]
    session = NativeSession(config, rows)
    session.anchor_deletions = {anchor: 1}
    adapter = SimplexChatAdapter(config, session_factory=lambda _: session)
    await adapter.start(ctx)
    try:
        assert adapter.state == "healthy"
        assert ctx.admit_inbound.await_count == 2
        admitted = set()
        for call in ctx.admit_inbound.call_args_list:
            assert call.args[0].event_kind == "message.created"
            assert call.args[1] == "recovered"
            native_id = call.args[0].source_native_ref.native_message_id
            admitted.add(native_id.rsplit(":", 1)[-1])
        assert admitted == {"140", "200"}
        # The sealed edit's row re-entered the walk and deduplicated.
        assert not any(
            call.args[0].event_kind == "message.edited"
            for call in ctx.admit_inbound.call_args_list
        )
        assert adapter.inbox.mutation_seen("group:1", 30, "edited:v30")
        # The rescan stopped at the unschedulable tail page.
        assert not any(call_args.get("before") == 1 for _, call_args in session.calls)
        assert session.started
    finally:
        await adapter.stop()


async def test_missing_anchor_rescan_stops_at_a_deletion_only_page(config, context):
    """The rescan walk bounds itself with discovery's own deletion gate.

    Discovery schedules a page around an unattributable deletion only
    when another row carries recoverable work, so a full-width
    deletion-only page is never a replay page; the rescan predicate
    applies the same attribution exclusion, and the walk stops there
    instead of turning the page's rows into the next anchor and reading
    one page deeper.
    """
    ctx, _ = context
    seen = [item(n) for n in range(1, 128)]
    first = SimplexChatAdapter(
        config,
        session_factory=lambda _: NativeSession(
            config, seen + [item(n) for n in range(131, 194)]
        ),
    )
    await first.start(ctx)
    try:
        assert not ctx.admit_inbound.await_count
        assert first.inbox.mutation_boundary("group:1")
    finally:
        await first.stop()
    # Four full pages, oldest first: seen rows, then a deletion-only page
    # (a moderated marker no actor can be attributed to), then a page
    # with an unseen create (300), then the newest page with another
    # unseen create (320). The create page's anchor is hard-deleted
    # between the discovery read and the replay re-read, so the rescan
    # walks from the newest page down onto the deletion-only page.
    deletion_page = [
        deleted_item(number, deleted_type="moderated") for number in range(210, 274)
    ]
    create_page = [item(n) for n in range(65, 128)] + [item(300)]
    newest_page = [item(n) for n in range(131, 194)] + [item(320)]
    rows = seen[:64] + deletion_page + create_page + newest_page
    anchor = rows[-64]["meta"]["itemId"]
    session = NativeSession(config, rows)
    session.anchor_deletions = {anchor: 1}
    adapter = SimplexChatAdapter(config, session_factory=lambda _: session)
    await adapter.start(ctx)
    try:
        assert adapter.state == "healthy"
        admitted = {
            call.args[0].source_native_ref.native_message_id.rsplit(":", 1)[-1]
            for call in ctx.admit_inbound.call_args_list
        }
        assert admitted == {"320", "300"}
        # No read derives its anchor from the deletion-only page: the
        # discovery scan walks past it under the page below's top row, and
        # the rescan walk must stop there instead of turning its rows into
        # the next anchor and reading one page deeper.
        assert not any(call_args.get("before") == 273 for _, call_args in session.calls)
        assert session.started
    finally:
        await adapter.stop()


async def test_missing_anchor_rescan_replays_pages_oldest_first(config, context):
    """Missing-anchor recovery keeps the discovery replay's page order.

    The discovery pass replays missed pages oldest-first; the bounded
    rescan that replaces a lost anchor's page admits the same way, so the
    older page's created evidence is admitted before the newer page's
    rows replay instead of the newest page landing first.
    """
    ctx, _ = context
    rows = [item(n) for n in range(1, 130)]
    first = SimplexChatAdapter(
        config, session_factory=lambda _: NativeSession(config, rows)
    )
    await first.start(ctx)
    try:
        assert not ctx.admit_inbound.await_count
        assert first.inbox.mutation_boundary("group:1")
    finally:
        await first.stop()
    # An unseen create lands in the older page and another at the newest
    # edge; the older page's anchor is hard-deleted between the discovery
    # read and the replay re-read, so the rescan walks both pages.
    rows.insert(40, item(200))
    rows.append(item(140))
    anchor = rows[-64]["meta"]["itemId"]
    session = NativeSession(config, rows)
    session.anchor_deletions = {anchor: 1}
    adapter = SimplexChatAdapter(config, session_factory=lambda _: session)
    await adapter.start(ctx)
    try:
        order = [
            call.args[0].source_native_ref.native_message_id.rsplit(":", 1)[-1]
            for call in ctx.admit_inbound.call_args_list
        ]
        assert order == ["200", "140"]
    finally:
        await adapter.stop()


async def test_rescan_ends_the_original_replay_walk(config, context):
    """The rescan owns every surviving page above its stop bound.

    When the oldest scheduled anchor dies, the replacement rescan admits
    the newest page's work and stops; resuming the original plan would
    admit an older surviving page after newer work and break the
    promised oldest-first admission order. The replay therefore ends
    after a rescan, and the surviving pages re-enter the next restart's
    discovery, which replays them oldest-first.
    """
    ctx, _ = context
    rows = [item(n) for n in range(1, 257)]
    first = SimplexChatAdapter(
        config, session_factory=lambda _: NativeSession(config, rows)
    )
    await first.start(ctx)
    try:
        assert not ctx.admit_inbound.await_count
        assert first.inbox.mutation_boundary("group:1")
    finally:
        await first.stop()
    # Three unseen creates across the history: one in the oldest page,
    # one in a middle page and one at the newest edge. The oldest page's
    # pagination anchor is hard-deleted between the discovery read and
    # its replay re-read, so the rescan walks from the newest page and
    # stops at the first unschedulable one.
    rows.insert(10, item(1000))
    rows.insert(101, item(1001))
    rows.append(item(1002))
    # The anchor that fetches the 1000-create's window is the 1001
    # window's oldest row.
    anchor = rows[67]["meta"]["itemId"]
    session = NativeSession(config, rows)
    session.anchor_deletions = {anchor: 1}
    adapter = SimplexChatAdapter(config, session_factory=lambda _: session)
    await adapter.start(ctx)
    try:
        refs = [
            call.args[0].source_native_ref.native_message_id.rsplit(":", 1)[-1]
            for call in ctx.admit_inbound.call_args_list
        ]
        # Only the rescan's newest page admitted: the middle page's older
        # create did not land after newer work.
        assert refs == ["1002"]
        assert adapter.state == "healthy"
    finally:
        await adapter.stop()
    # The deferred pages re-enter the next restart's discovery and admit
    # oldest-first.
    ctx.admit_inbound.reset_mock()
    again_session = NativeSession(config, session.rows)
    again = SimplexChatAdapter(config, session_factory=lambda _: again_session)
    await again.start(ctx)
    try:
        refs = [
            call.args[0].source_native_ref.native_message_id.rsplit(":", 1)[-1]
            for call in ctx.admit_inbound.call_args_list
        ]
        assert refs == ["1000", "1001"]
    finally:
        await again.stop()


async def test_rescan_replay_rereads_each_derived_page(config, context):
    """The rescan replays re-read pages, not the walk's captured rows.

    The walk retains replacement anchors only. A row the native
    controller applies into a walked window after the walk read it but
    before the oldest-first replay re-reads it must admit through the
    re-read, the same contract the discovery replay follows.
    """
    ctx, _ = context
    rows = [item(n) for n in range(1, 130)]
    first = SimplexChatAdapter(
        config, session_factory=lambda _: NativeSession(config, rows)
    )
    await first.start(ctx)
    try:
        assert not ctx.admit_inbound.await_count
        assert first.inbox.mutation_boundary("group:1")
    finally:
        await first.stop()
    rows.insert(40, item(200))
    rows.append(item(140))
    anchor = rows[-64]["meta"]["itemId"]

    class AppliedBetweenWalkAndReplay(NativeSession):
        """Feed one unseen row into the newest window mid-recovery."""

        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            self.anchor_deletions = {anchor: 1}
            self.saw_missing = False
            self.injected = False

        async def call(self, op, **args):
            result = await super().call(op, **args)
            if op == "history" and result.get("anchor") == "missing":
                self.saw_missing = True
            elif (
                op == "history"
                and self.saw_missing
                and not self.injected
                and args.get("before")
            ):
                # The rescan walk's first derived-page read: the row
                # lands in the newest window, which only re-reads at the
                # replay.
                self.rows.append(item(999))
                self.injected = True
            return result

    recovery = AppliedBetweenWalkAndReplay(config, rows)
    adapter = SimplexChatAdapter(config, session_factory=lambda _: recovery)
    await adapter.start(ctx)
    try:
        refs = [
            call.args[0].source_native_ref.native_message_id.rsplit(":", 1)[-1]
            for call in ctx.admit_inbound.call_args_list
        ]
        # The applied row re-classified under the re-read and admitted
        # after the older page, the recovery order staying oldest-first.
        assert refs == ["200", "140", "999"]
        assert recovery.injected
        assert adapter.state == "healthy"
    finally:
        await adapter.stop()


async def test_missing_discovery_anchor_rewalks_from_the_newest_page(config, context):
    """A discovery read survives losing its own pagination anchor.

    The anchor row is deleted before the discovery walk reads the page
    below it: the walk restarts from the newest page the typed outcome
    carries, re-derives shifted anchors and recovers the same rows under
    them — the replay never sees the dead anchor.
    """
    ctx, _ = context
    rows = [item(n) for n in range(1, 130)]
    rows[29] = edited_item(30)
    first = SimplexChatAdapter(
        config, session_factory=lambda _: NativeSession(config, rows)
    )
    await first.start(ctx)
    try:
        assert first.inbox.mutation_seen("group:1", 30, "edited:v30")
    finally:
        await first.stop()
    rows.insert(40, item(200))
    rows.append(item(140))
    anchor = rows[-64]["meta"]["itemId"]
    session = NativeSession(config, rows)
    session.anchor_deletions = {anchor: 0}
    adapter = SimplexChatAdapter(config, session_factory=lambda _: session)
    await adapter.start(ctx)
    try:
        assert adapter.state == "healthy"
        assert ctx.admit_inbound.await_count == 2
        admitted = set()
        for call in ctx.admit_inbound.call_args_list:
            assert call.args[0].event_kind == "message.created"
            assert call.args[1] == "recovered"
            native_id = call.args[0].source_native_ref.native_message_id
            admitted.add(native_id.rsplit(":", 1)[-1])
        assert admitted == {"140", "200"}
        assert not any(
            call.args[0].event_kind == "message.edited"
            for call in ctx.admit_inbound.call_args_list
        )
        # The dead anchor was read exactly once, at the discovery pass.
        anchor_reads = [
            call_args
            for op, call_args in session.calls
            if op == "history" and call_args.get("before") == anchor
        ]
        assert len(anchor_reads) == 1
        assert session.started
    finally:
        await adapter.stop()


async def test_missing_deep_anchor_rewalks_instead_of_aborting(config, context):
    """A discovery walk loses a deep anchor without aborting startup.

    The deleted anchor sat below the newest page, so the newest page the
    typed outcome carries still starts at the walk's previous anchor: a
    stale anchor set would read that as pagination not advancing and abort
    the start. The recovery resets the anchor set and re-derives the walk,
    recovering the deep pages under freshly derived anchors.
    """
    ctx, _ = context
    rows = [item(n) for n in range(1, 194)]
    rows[29] = edited_item(30)
    first = SimplexChatAdapter(
        config, session_factory=lambda _: NativeSession(config, rows)
    )
    await first.start(ctx)
    try:
        assert first.inbox.mutation_seen("group:1", 30, "edited:v30")
    finally:
        await first.stop()
    rows.append(item(210))
    anchor = rows[-128]["meta"]["itemId"]
    session = NativeSession(config, rows)
    session.anchor_deletions = {anchor: 0}
    adapter = SimplexChatAdapter(config, session_factory=lambda _: session)
    await adapter.start(ctx)
    try:
        assert adapter.state == "healthy"
        assert ctx.admit_inbound.await_count == 1
        call = ctx.admit_inbound.call_args_list[0]
        assert call.args[0].event_kind == "message.created"
        assert call.args[1] == "recovered"
        native_id = call.args[0].source_native_ref.native_message_id
        assert native_id.rsplit(":", 1)[-1] == "210"
        # The deep sealed edit re-entered the rewalk and deduplicated.
        assert not any(
            call.args[0].event_kind == "message.edited"
            for call in ctx.admit_inbound.call_args_list
        )
        assert adapter.inbox.mutation_seen("group:1", 30, "edited:v30")
        assert session.started
    finally:
        await adapter.stop()


async def test_restart_recovers_backdated_items_without_repeating_live_admission(
    config, context
):
    ctx, checkpoints = context
    rows = [item(10)]
    first = NativeSession(config, rows)
    adapter = SimplexChatAdapter(config, session_factory=lambda _: first)
    await adapter.start(ctx)
    first.incoming(item(12))
    await wait_until(lambda: ctx.admit_inbound.await_count == 1)
    await adapter.stop()
    rows.insert(0, item(13))  # Earlier native timestamp, higher database ID.
    second = NativeSession(config, rows)
    adapter = SimplexChatAdapter(config, session_factory=lambda _: second)
    await adapter.start(ctx)
    try:
        assert ctx.admit_inbound.await_count == 2
        assert ctx.admit_inbound.call_args.args[
            0
        ].source_native_ref.native_message_id.endswith(":13")
        assert ctx.admit_inbound.call_args.args[1] == "recovered"
        assert checkpoints["simplexchat:1:group:1"].cursor == "initialized"
    finally:
        await adapter.stop()


async def test_failed_admission_retries_same_uuid_and_does_not_seal_live_ids(
    config, context
):
    ctx, checkpoints = context
    session = NativeSession(config)
    adapter = SimplexChatAdapter(config, session_factory=lambda _: session)
    await adapter.start(ctx)
    try:
        ctx.admit_inbound.side_effect = RuntimeError("storage unavailable")
        session.incoming(item(1))
        await wait_until(lambda: adapter.admission_failures > 0)
        original = ctx.admit_inbound.call_args.args[0].event_id
        assert checkpoints["simplexchat:1:group:1"].cursor == "initialized"
        ctx.admit_inbound.side_effect = None
        await wait_until(lambda: adapter.state == "healthy")
        assert ctx.admit_inbound.call_args.args[0].event_id == original
        assert adapter.inbox.contains("group:1", 1)
    finally:
        await adapter.stop()


async def test_recovery_admission_failure_does_not_advance_checkpoint(config, context):
    ctx, checkpoints = context
    # Establish the baseline and retain its inbox before simulating restart.
    initial = SimplexChatAdapter(
        config, session_factory=lambda _: NativeSession(config, [item(10)])
    )
    await initial.start(ctx)
    await initial.stop()
    ctx.admit_inbound.side_effect = RuntimeError("admission refused")
    session = NativeSession(config, [item(10), item(11)])
    adapter = SimplexChatAdapter(config, session_factory=lambda _: session)
    with pytest.raises(RuntimeError, match="admission refused"):
        await adapter.start(ctx)
    assert not session.started
    assert session.closed
    assert checkpoints["simplexchat:1:group:1"].cursor == "initialized"


async def test_confirmed_attempt_is_idempotent_and_provenance_is_immutable(
    config, context
):
    session = NativeSession(config)
    adapter = SimplexChatAdapter(config, session_factory=lambda _: session)
    await adapter.start(context[0])
    try:
        result = await adapter.deliver(rendered(attempt()))
        duplicate = await adapter.deliver(rendered(attempt()))
        assert result.native_message_id == duplicate.native_message_id
        assert result.confirmation_level == "local_queue"
        assert len(session.sent) == 1
        with pytest.raises(AdapterPermanentError):
            await adapter.deliver(rendered(replace(attempt(), source="retry")))
        with pytest.raises(AdapterPermanentError):
            await adapter.deliver(rendered())
    finally:
        await adapter.stop()


async def test_uncertain_native_handoff_blocks_resubmission_across_restart(
    config, context
):
    first = NativeSession(config)
    first.fail_send = True
    adapter = SimplexChatAdapter(config, session_factory=lambda _: first)
    await adapter.start(context[0])
    with pytest.raises(AdapterPermanentError):
        await adapter.deliver(rendered(attempt()))
    await adapter.stop()
    second = NativeSession(config)
    adapter = SimplexChatAdapter(config, session_factory=lambda _: second)
    await adapter.start(context[0])
    try:
        for number in (1, 2):
            with pytest.raises(AdapterPermanentError):
                await adapter.deliver(rendered(attempt(number)))
        assert not second.sent
    finally:
        await adapter.stop()


async def test_live_edit_admits_mutation_once_and_keeps_created_ledger(config, context):
    ctx, _ = context
    session = NativeSession(config)
    adapter = SimplexChatAdapter(config, session_factory=lambda _: session)
    await adapter.start(ctx)
    try:
        session.incoming(item(7))
        await wait_until(lambda: ctx.admit_inbound.await_count == 1)
        assert ctx.admit_inbound.call_args.args[0].event_kind == "message.created"
        # The native store carries the edit as version 12 over the original
        # version 7; the admitted mutation resolves its key and body from
        # that store snapshot, not from the feed row.
        session.versions[7] = [
            version(7, "Hello <SimpleX> & 世界"),
            version(12, "Edited body"),
        ]
        session.incoming(edited_item(7))
        await wait_until(lambda: ctx.admit_inbound.await_count == 2)
        event = ctx.admit_inbound.call_args.args[0]
        assert event.event_kind == "message.edited"
        assert event.payload == {"body": "Edited body"}
        assert (
            event.relations[0].target_native_ref.native_message_id
            == "profile-uuid:user:1:group:1:item:7"
        )
        assert event.source_native_ref.native_message_id.endswith(":item:7:edited:v12")
        assert ctx.admit_inbound.call_args.args[1] == "live"
        assert adapter.inbox.contains("group:1", 7)
        assert adapter.inbox.mutation_seen("group:1", 7, "edited:v12")
        # A read bump of chat_items.updated_at (the native client stamps it
        # on reads) cannot manufacture a second revision: itemVersions stay
        # put, so the replayed row dedups under the same version key.
        session.incoming(edited_item(7, updated_at="2026-12-18T00:00:00Z"))
        await wait_until(lambda: not session.events)
        assert ctx.admit_inbound.await_count == 2
    finally:
        await adapter.stop()


async def test_remote_delete_admits_mutation_and_scopes_the_original(config, context):
    ctx, _ = context
    session = NativeSession(config)
    adapter = SimplexChatAdapter(config, session_factory=lambda _: session)
    await adapter.start(ctx)
    try:
        session.incoming(deleted_item(8))
        await wait_until(lambda: ctx.admit_inbound.await_count == 1)
        event = ctx.admit_inbound.call_args.args[0]
        assert event.event_kind == "message.deleted"
        assert event.relations[0].relation_type == "delete"
        assert (
            event.relations[0].target_native_ref.native_message_id
            == "profile-uuid:user:1:group:1:item:8"
        )
        assert adapter.inbox.contains("group:1", 8)
        assert adapter.inbox.mutation_seen("group:1", 8, "deleted")
    finally:
        await adapter.stop()


async def test_failed_mutation_admission_retries_without_sealing(config, context):
    ctx, _ = context
    session = NativeSession(config)
    adapter = SimplexChatAdapter(config, session_factory=lambda _: session)
    await adapter.start(ctx)
    try:
        ctx.admit_inbound.side_effect = RuntimeError("storage unavailable")
        session.incoming(edited_item(7))
        await wait_until(lambda: adapter.admission_failures > 0)
        original = ctx.admit_inbound.call_args.args[0].event_id
        assert not adapter.inbox.mutation_seen("group:1", 7, "edited:v7")
        ctx.admit_inbound.side_effect = None
        await wait_until(lambda: adapter.state == "healthy")
        await wait_until(lambda: ctx.admit_inbound.await_count == 2)
        assert ctx.admit_inbound.call_args.args[0].event_id == original
        assert adapter.inbox.mutation_seen("group:1", 7, "edited:v7")
    finally:
        await adapter.stop()


async def test_restart_recovers_edited_rows_without_created_backfill_or_repeat(
    config, context
):
    ctx, _ = context
    first = SimplexChatAdapter(
        config, session_factory=lambda _: NativeSession(config, [item(10)])
    )
    await first.start(ctx)
    await first.stop()
    rows = [item(10), edited_item(13)]
    ctx.admit_inbound.reset_mock()
    second = SimplexChatAdapter(
        config, session_factory=lambda _: NativeSession(config, rows)
    )
    await second.start(ctx)
    try:
        assert ctx.admit_inbound.await_count == 1
        call = ctx.admit_inbound.call_args_list[0]
        assert call.args[0].event_kind == "message.edited"
        assert call.args[1] == "recovered"
        assert second.inbox.contains("group:1", 13)
        assert second.inbox.mutation_seen("group:1", 13, "edited:v13")
    finally:
        await second.stop()
    ctx.admit_inbound.reset_mock()
    replayed = SimplexChatAdapter(
        config, session_factory=lambda _: NativeSession(config, rows)
    )
    await replayed.start(ctx)
    try:
        assert not ctx.admit_inbound.called
    finally:
        await replayed.stop()


async def test_recovery_ledger_writes_batch_by_history_page(
    config, context, monkeypatch
):
    """Baseline sealing, recovery replay and skip seals commit per page.

    The ledger runs with ``synchronous=FULL``, so one synchronous commit
    per recovered mutation stalls the page: completed revisions and their
    consumed IDs batch into one page transaction, like the recovered ID
    writes already do. Live ingress keeps the per-record transaction.
    """
    ctx, _ = context
    calls: list[str] = []
    real_single = InboxLedger.mutation_admitted
    real_many = getattr(InboxLedger, "mutation_admitted_many", None)

    def spy_single(self, channel, item_id, revision, *, consume_item):
        calls.append(f"single:{item_id}:{revision}")
        return real_single(self, channel, item_id, revision, consume_item=consume_item)

    def spy_many(self, channel, revisions, *, consume_item):
        calls.append(f"many:{len(revisions)}:{consume_item}")
        return real_many(self, channel, revisions, consume_item=consume_item)

    monkeypatch.setattr(InboxLedger, "mutation_admitted", spy_single)
    monkeypatch.setattr(InboxLedger, "mutation_admitted_many", spy_many, raising=False)

    def commits():
        return [call for call in calls if call.startswith("many")]

    # First use: the baseline seals its edit revision in the page batch.
    baseline = SimplexChatAdapter(
        config,
        session_factory=lambda _: NativeSession(config, [item(10), edited_item(20)]),
    )
    await baseline.start(ctx)
    sealed_at_baseline = baseline.inbox.mutation_seen("group:1", 20, "edited:v20")
    await baseline.stop()
    assert commits() == ["many:1:False"]
    assert not [call for call in calls if call.startswith("single")]
    assert sealed_at_baseline
    calls.clear()

    # Restart: discovery seals the unattributable deletion and the replay
    # seals the admitted edit, each batched once per page.
    rows = [
        edited_item(10, text="newer"),
        deleted_item(40),
    ]
    session = NativeSession(config, rows, versions={10: [version(13, "newer")]})
    adapter = SimplexChatAdapter(config, session_factory=lambda _: session)
    await adapter.start(ctx)
    try:
        assert ctx.admit_inbound.await_count == 1
        assert ctx.admit_inbound.call_args.args[0].event_kind == "message.edited"
        assert adapter.recovery_deletion_skips == 1
        assert adapter.inbox.mutation_seen("group:1", 10, "edited:v13")
        assert adapter.inbox.contains("group:1", 10)
        assert adapter.inbox.mutation_seen("group:1", 40, "deleted")
        assert sorted(commits()) == ["many:1:False", "many:1:True"]
        assert not [call for call in calls if call.startswith("single")]
    finally:
        await adapter.stop()


async def test_failed_admission_keeps_the_resolved_edit_stable(config, context):
    """An admission retry reuses the held resolution instead of advancing.

    The live retry keeps the feed row, not the admitted event: the
    resolved version and revision ride with the record until admission
    and the ledger seal succeed, so the retry submits the same canonical
    UUID even when the native store gained a newer version meanwhile.
    """
    ctx, _ = context
    session = NativeSession(config, versions={30: [version(12, "v12 body")]})
    adapter = SimplexChatAdapter(config, session_factory=lambda _: session)
    await adapter.start(ctx)
    try:
        ctx.admit_inbound.side_effect = RuntimeError("storage unavailable")
        session.incoming(edited_item(30, text="feed text"))
        await wait_until(lambda: adapter.admission_failures > 0)
        first = ctx.admit_inbound.call_args.args[0]
        assert first.payload == {"body": "v12 body"}
        # The native store gains v15 before the retry: re-resolving would
        # submit a different UUID and drop v12 on the floor.
        session.versions[30].append(version(15, "v15 body"))
        ctx.admit_inbound.side_effect = None
        await wait_until(lambda: ctx.admit_inbound.await_count == 2)
        await wait_until(lambda: adapter.state == "healthy")
        second = ctx.admit_inbound.call_args.args[0]
        assert second.event_id == first.event_id
        assert second.payload == {"body": "v12 body"}
        assert adapter.inbox.mutation_seen("group:1", 30, "edited:v12")
        assert not adapter.inbox.mutation_seen("group:1", 30, "edited:v15")
        assert len([call for call in session.calls if call[0] == "item_versions"]) == 1
    finally:
        await adapter.stop()


async def test_failed_pending_put_retries_the_resolution_before_admission(
    config, context, monkeypatch
):
    """A failed pending-edit put retries the whole resolution, not the record.

    The resolution commits durably before it reaches the live record: while
    the put fails, nothing durable exists and nothing reaches core, and the
    retry re-resolves and re-puts instead of riding a populated holder past
    the write. Once the put lands, admission proceeds under the resolved
    revision's canonical UUID.
    """
    ctx, _ = context
    session = NativeSession(config)
    adapter = SimplexChatAdapter(config, session_factory=lambda _: session)
    await adapter.start(ctx)
    try:
        session.incoming(item(7))
        await wait_until(lambda: ctx.admit_inbound.await_count == 1)
        session.versions[7] = [
            version(7, "Hello <SimpleX> & 世界"),
            version(12, "Edited body"),
        ]
        real_put = InboxLedger.pending_edit_put
        puts: list[int] = []
        release = asyncio.Event()

        def flaky_put(self, channel, item_id, version_id, version):
            puts.append(version_id)
            if not release.is_set():
                raise RuntimeError("ledger unavailable")
            return real_put(self, channel, item_id, version_id, version)

        monkeypatch.setattr(InboxLedger, "pending_edit_put", flaky_put)
        session.incoming(edited_item(7))
        await wait_until(lambda: puts and adapter.state == "degraded")
        # The failed write committed nothing and admitted nothing.
        assert ctx.admit_inbound.await_count == 1
        assert adapter.inbox.pending_edit("group:1", 7) is None
        assert all(p == 12 for p in puts)
        release.set()
        await wait_until(lambda: ctx.admit_inbound.await_count == 2)
        await wait_until(lambda: adapter.state == "healthy")
        event = ctx.admit_inbound.call_args.args[0]
        assert event.payload == {"body": "Edited body"}
        assert event.source_native_ref.native_message_id.endswith(":item:7:edited:v12")
        assert adapter.inbox.mutation_seen("group:1", 7, "edited:v12")
        assert adapter.inbox.pending_edit("group:1", 7) is None
        # Every blocked attempt re-resolved and re-put: the lookup count
        # tracks the put attempts, so no holder short-circuited the write.
        lookups = [call for call in session.calls if call[0] == "item_versions"]
        assert len(lookups) == len(puts) >= 2
    finally:
        await adapter.stop()


async def test_malformed_version_rows_stay_retryable_and_unsealed(config, context):
    """A row the codec would reject must not resolve, seal or consume.

    A version row with a usable id but without the fields decode needs —
    a parseable ``itemVersionTs`` or a ``msgContent`` body — used to
    resolve, produce no event and still seal its revision, suppressing a
    later complete lookup of the same version. A well-formed non-text
    version keeps consuming the edit without an event, under its
    resolved revision.
    """
    ctx, _ = context
    session = NativeSession(config)
    adapter = SimplexChatAdapter(config, session_factory=lambda _: session)
    await adapter.start(ctx)
    try:
        session.incoming(item(7))
        await wait_until(lambda: ctx.admit_inbound.await_count == 1)
        # A valid id with valid text but no usable timestamp is malformed.
        session.versions[7] = [version(41, "body", itemVersionTs=None)]
        session.incoming(edited_item(7))
        await wait_until(lambda: adapter.state == "degraded")
        assert ctx.admit_inbound.await_count == 1
        assert not adapter.inbox.mutation_seen("group:1", 7, "edited:v41")
        # A missing msgContent body is malformed the same way.
        session.versions[7] = [{"chatItemVersionId": 42, "itemVersionTs": UPDATED_AT}]
        await wait_until(lambda: adapter.admission_failures >= 2)
        assert ctx.admit_inbound.await_count == 1
        assert not adapter.inbox.mutation_seen("group:1", 7, "edited:v42")
        # A text-typed version without a text field is malformed the same
        # way: resolving and sealing it would suppress the later complete
        # lookup of the same version.
        session.versions[7] = [version(44, msgContent={"type": "text"})]
        await wait_until(lambda: adapter.admission_failures >= 3)
        assert ctx.admit_inbound.await_count == 1
        assert not adapter.inbox.mutation_seen("group:1", 7, "edited:v44")
        # A version body without a type discriminator is malformed the
        # same way: no codec outcome can consume it.
        session.versions[7] = [version(45, msgContent={})]
        await wait_until(lambda: adapter.admission_failures >= 4)
        assert ctx.admit_inbound.await_count == 1
        assert not adapter.inbox.mutation_seen("group:1", 7, "edited:v45")
        # The later complete lookup of the same version admits it.
        session.versions[7] = [version(44, "Complete body")]
        await wait_until(lambda: ctx.admit_inbound.await_count == 2)
        await wait_until(lambda: adapter.state == "healthy")
        assert ctx.admit_inbound.call_args.args[0].payload == {"body": "Complete body"}
        assert adapter.inbox.mutation_seen("group:1", 7, "edited:v44")
        # A well-formed non-text version still consumes the edit without
        # an event, under its resolved revision.
        session.versions[7] = [
            version(43, msgContent={"type": "file", "name": "notes.pdf"})
        ]
        session.incoming(edited_item(7))
        await wait_until(lambda: not session.events)
        assert ctx.admit_inbound.await_count == 2
        assert adapter.inbox.mutation_seen("group:1", 7, "edited:v43")
        # An image-typed version resolves the same way: the string
        # discriminator admits a non-text body shape.
        session.versions[7] = [version(46, msgContent={"type": "image"})]
        session.incoming(edited_item(7))
        await wait_until(lambda: not session.events)
        assert ctx.admit_inbound.await_count == 2
        assert adapter.inbox.mutation_seen("group:1", 7, "edited:v46")
    finally:
        await adapter.stop()


async def test_unverified_version_lookup_keeps_the_edit_retryable(config, context):
    """A failed or unverified item-info lookup never seals or drops the row."""
    ctx, _ = context
    session = NativeSession(config)
    adapter = SimplexChatAdapter(config, session_factory=lambda _: session)
    await adapter.start(ctx)
    try:
        session.incoming(item(7))
        await wait_until(lambda: ctx.admit_inbound.await_count == 1)
        session.versions[7] = None
        session.incoming(edited_item(7))
        await wait_until(lambda: adapter.state == "degraded")
        assert ctx.admit_inbound.await_count == 1
        assert not adapter.inbox.mutation_seen("group:1", 7, "edited:v12")
        # Malformed version rows stay unverified: the retry never falls back
        # to the volatile updatedAt stamp.
        session.versions[7] = [{"chatItemVersionId": "12"}]
        await wait_until(lambda: adapter.admission_failures >= 2)
        assert ctx.admit_inbound.await_count == 1
        # Once the lookup verifies, the still-pending row admits unchanged.
        session.versions[7] = [
            version(7, "Hello <SimpleX> & 世界"),
            version(12, "Edited body"),
        ]
        await wait_until(lambda: ctx.admit_inbound.await_count == 2)
        await wait_until(lambda: adapter.state == "healthy")
        event = ctx.admit_inbound.call_args.args[0]
        assert event.source_native_ref.native_message_id.endswith(":item:7:edited:v12")
        assert adapter.inbox.mutation_seen("group:1", 7, "edited:v12")
    finally:
        await adapter.stop()


async def test_absent_item_drops_the_pending_edit_and_admits_the_next_event(
    config, context
):
    """A terminal-absent edit row drops with evidence; the queue advances."""
    ctx, _ = context
    session = NativeSession(config)
    adapter = SimplexChatAdapter(config, session_factory=lambda _: session)
    await adapter.start(ctx)
    try:
        session.incoming(item(7))
        await wait_until(lambda: ctx.admit_inbound.await_count == 1)
        session.versions[7] = {"outcome": "absent"}
        session.incoming(edited_item(7))
        session.incoming(item(9))
        await wait_until(lambda: ctx.admit_inbound.await_count == 2)
        event = ctx.admit_inbound.call_args.args[0]
        assert event.event_kind == "message.created"
        assert event.source_native_ref.native_message_id.endswith(":item:9")
        assert adapter.absent_edit_drops == 1
        assert not adapter.inbox.mutation_seen("group:1", 7, "deleted")
        # The drop is terminal, not a degradation: the loop stays healthy.
        await wait_until(lambda: adapter.state == "healthy")
    finally:
        await adapter.stop()


async def test_unverified_head_edit_defers_while_later_records_admit(config, context):
    """A persistently unverified head edit defers to a bounded tail.

    Live ingress stays FIFO only up to the first verifiable record: an
    edit whose version lookup does not verify re-enqueues behind the
    batch with its resolution holder, so unrelated records admit and
    polling resumes while the edit retries. Once the lookup verifies,
    the deferred edit admits under its resolved revision.
    """
    ctx, _ = context
    session = NativeSession(config)
    adapter = SimplexChatAdapter(config, session_factory=lambda _: session)
    await adapter.start(ctx)
    try:
        session.incoming(item(7))
        await wait_until(lambda: ctx.admit_inbound.await_count == 1)
        # The batch's head edit never verifies while an unrelated created
        # row rides behind it in the same wake.
        session.versions[7] = None
        session.incoming(edited_item(7))
        session.incoming(item(9))
        await wait_until(lambda: ctx.admit_inbound.await_count == 2)
        event = ctx.admit_inbound.call_args.args[0]
        assert event.event_kind == "message.created"
        assert event.source_native_ref.native_message_id.endswith(":item:9")
        assert not adapter.inbox.mutation_seen("group:1", 7, "edited:v7")
        # Polling resumed past the deferred edit: a later record admits.
        session.incoming(item(11))
        await wait_until(lambda: ctx.admit_inbound.await_count == 3)
        assert (
            ctx.admit_inbound.call_args.args[0].source_native_ref.native_message_id
        ).endswith(":item:11")
        # Once the lookup verifies, the deferred edit admits before any
        # later edit of the same item resolves its own revision.
        session.versions[7] = [
            version(7, "Hello <SimpleX> & 世界"),
            version(12, "Edited body"),
        ]
        await wait_until(lambda: ctx.admit_inbound.await_count == 4)
        event = ctx.admit_inbound.call_args.args[0]
        assert event.event_kind == "message.edited"
        assert event.payload == {"body": "Edited body"}
        assert event.source_native_ref.native_message_id.endswith(":item:7:edited:v12")
        await wait_until(lambda: adapter.state == "healthy")
        assert adapter.inbox.mutation_seen("group:1", 7, "edited:v12")
    finally:
        await adapter.stop()


async def test_deferred_edit_holds_same_item_records_behind_it(config, context):
    """Records of the deferred edit's item stay behind it in the queue.

    A deletion of the same item needs no version lookup, so nothing but
    the queue order keeps it from overtaking the edit deferred ahead of
    it: the deferral moves the whole item group to the tail, and the
    verified edit admits before the deletion of the same item.
    """
    ctx, _ = context
    session = NativeSession(config)
    adapter = SimplexChatAdapter(config, session_factory=lambda _: session)
    await adapter.start(ctx)
    try:
        session.incoming(item(7))
        await wait_until(lambda: ctx.admit_inbound.await_count == 1)
        session.versions[7] = None
        session.incoming(edited_item(7))
        session.incoming(deleted_item(7))
        session.incoming(item(9))
        await wait_until(lambda: ctx.admit_inbound.await_count == 2)
        assert ctx.admit_inbound.call_args.args[0].event_kind == "message.created"
        assert not adapter.inbox.mutation_seen("group:1", 7, "deleted")
        session.versions[7] = [
            version(7, "Hello <SimpleX> & 世界"),
            version(12, "Edited body"),
        ]
        await wait_until(lambda: ctx.admit_inbound.await_count == 4)
        kinds = [call.args[0].event_kind for call in ctx.admit_inbound.call_args_list]
        assert kinds == [
            "message.created",
            "message.created",
            "message.edited",
            "message.deleted",
        ]
        refs = [
            call.args[0].source_native_ref.native_message_id
            for call in ctx.admit_inbound.call_args_list
        ]
        assert refs[2].endswith(":item:7:edited:v12")
        assert adapter.inbox.mutation_seen("group:1", 7, "deleted")
        await wait_until(lambda: adapter.state == "healthy")
    finally:
        await adapter.stop()


async def test_persistently_unverified_edit_drops_with_evidence(config, context):
    """Past the deferral bound the edit drops with evidence, not a stall."""
    ctx, _ = context
    session = NativeSession(config)
    adapter = SimplexChatAdapter(config, session_factory=lambda _: session)
    await adapter.start(ctx)
    try:
        session.incoming(item(7))
        await wait_until(lambda: ctx.admit_inbound.await_count == 1)
        session.versions[7] = None
        session.incoming(edited_item(7))
        session.incoming(item(9))
        await wait_until(lambda: adapter.unverified_edit_drops == 1)
        # The dropped edit leaves its revision unsealed for restart
        # discovery and emits no event of its own: only the two created
        # rows admitted.
        assert ctx.admit_inbound.await_count == 2
        assert not adapter.inbox.mutation_seen("group:1", 7, "edited:v7")
        # The queue survived the drop: a later record still admits and
        # the loop drains to healthy instead of retrying forever.
        session.incoming(item(11))
        await wait_until(lambda: ctx.admit_inbound.await_count == 3)
        event = ctx.admit_inbound.call_args.args[0]
        assert event.event_kind == "message.created"
        assert event.source_native_ref.native_message_id.endswith(":item:11")
        await wait_until(lambda: adapter.state == "healthy")
    finally:
        await adapter.stop()


async def test_sustained_unverified_stream_restarts_at_the_pending_bound(
    config, context
):
    """The combined pending buffer carries its own record bound.

    Each cycle appends another native batch while every record's lookup
    stays unverified: deferrals drain one head retry per cycle, so the
    drop bound cannot keep up with sustained arrivals and the buffer
    grows without the native queue's own guard seeing it. The record
    bound restarts the owner through the permanent-failure path, and
    restart discovery recovers the unsealed rows.
    """
    ctx, _ = context
    rows: list[dict] = []
    session = NativeSession(config, rows)
    adapter = SimplexChatAdapter(config, session_factory=lambda _: session)
    await adapter.start(ctx)
    try:
        session.incoming(item(7))
        await wait_until(lambda: ctx.admit_inbound.await_count == 1)
        # A fresh unverified edit for every record: nothing can complete,
        # so every cycle appends its batch behind the stuck deferrals.
        for number in range(300):
            session.versions[500 + number] = None
            session.incoming(edited_item(500 + number))
            rows.append(session.rows.pop())
        await wait_until(lambda: adapter.state == "failed")
        assert session.closed
        # Restart discovery recovers the unsealed edits once the lookups
        # verify: the failed cycle dropped nothing and sealed nothing.
        assert adapter.unverified_edit_drops == 0
        session.versions.update(
            {
                500 + number: [version(500 + number, "Hello <SimpleX> & 世界")]
                for number in range(300)
            }
        )
        ctx.admit_inbound.reset_mock()
        # The failed cycle stopped its session: recovery replays through a
        # fresh worker over the same history.
        again_session = NativeSession(config, rows, session.versions)
        again = SimplexChatAdapter(config, session_factory=lambda _: again_session)
        await again.start(ctx)
        try:
            await wait_until(lambda: ctx.admit_inbound.await_count == 300)
            kinds = {
                call.args[0].event_kind for call in ctx.admit_inbound.call_args_list
            }
            assert kinds == {"message.edited"}
            assert again.state == "healthy"
        finally:
            await again.stop()
    finally:
        await adapter.stop()


async def test_ineligible_edit_rows_never_read_versions(config, context):
    """Direction-gated edits drop before the native version lookup.

    The pinned subscriber can emit a text update for an ineligible row
    (a channel-as-sender item reads as groupSnd to the codec): the row
    must be rejected without the lookup, whose unverified outcome would
    otherwise strand live admission behind a row no version can fix.
    """
    ctx, _ = context
    session = NativeSession(config)
    adapter = SimplexChatAdapter(config, session_factory=lambda _: session)
    await adapter.start(ctx)
    try:
        session.incoming(edited_item(30, chatDir={"type": "groupSnd"}))
        await wait_until(lambda: adapter.state == "healthy" and not session.events)
        assert not ctx.admit_inbound.called
        assert not any(op == "item_versions" for op, _ in session.calls)
        assert not adapter.inbox.mutation_seen("group:1", 30, "edited:v30")
    finally:
        await adapter.stop()


async def test_ineligible_history_edits_skip_baseline_lookups(config, context):
    """The first-use baseline gates edit rows before their version reads."""
    ctx, _ = context
    session = NativeSession(
        config, [item(10), edited_item(11, chatDir={"type": "groupSnd"})]
    )
    adapter = SimplexChatAdapter(config, session_factory=lambda _: session)
    await adapter.start(ctx)
    try:
        assert not ctx.admit_inbound.called
        assert not any(op == "item_versions" for op, _ in session.calls)
        assert not adapter.inbox.mutation_seen("group:1", 11, "edited:v11")
        assert adapter.inbox.initialized("group:1")
        assert adapter.inbox.contains("group:1", 10)
    finally:
        await adapter.stop()


async def test_edit_body_comes_from_the_max_version_row_not_the_feed_row(
    config, context
):
    """Key and body resolve from one snapshot: a stale feed text never wins."""
    ctx, _ = context
    session = NativeSession(config)
    adapter = SimplexChatAdapter(config, session_factory=lambda _: session)
    await adapter.start(ctx)
    try:
        session.incoming(item(7))
        await wait_until(lambda: ctx.admit_inbound.await_count == 1)
        # The max version row carries "Latest"; the feed row still carries
        # the stale baseline text under the same item.
        session.versions[7] = [version(7, "Stale"), version(12, "Latest")]
        session.incoming(edited_item(7, text="Stale"))
        await wait_until(lambda: ctx.admit_inbound.await_count == 2)
        event = ctx.admit_inbound.call_args.args[0]
        assert event.event_kind == "message.edited"
        assert event.payload == {"body": "Latest"}
        assert event.source_native_ref.native_message_id.endswith(":item:7:edited:v12")
        # The later feed row for v12 dedups once it drains: processed
        # against the store that still stops at v12, the sealed revision
        # cannot admit again. The store advances to v15 only after that
        # processing, so the dedup never races the store's next version.
        session.incoming(
            edited_item(7, text="Latest", updated_at="2026-12-18T00:00:00Z")
        )
        await wait_until(lambda: not session.events)
        assert ctx.admit_inbound.await_count == 2
        assert [row["chatItemVersionId"] for row in session.versions[7]] == [7, 12]
        session.versions[7].append(version(15, "Second"))
    finally:
        await adapter.stop()


async def test_newest_only_reply_admits_the_event_the_full_list_admitted(
    config, context
):
    """The worker's shaped newest-row reply resolves like the full list.

    The item-versions reply carries only the max-id version row, so the
    adapter's resolution and admission stay identical to the full-list
    contract the same native store served before the shaping.
    """
    ctx, _ = context
    session = NativeSession(
        config, versions={30: [version(7, "Hello"), version(12, "Edited body")]}
    )
    adapter = SimplexChatAdapter(config, session_factory=lambda _: session)
    await adapter.start(ctx)
    try:
        session.incoming(edited_item(30, text="Hello"))
        await wait_until(lambda: ctx.admit_inbound.await_count == 1)
        event = ctx.admit_inbound.call_args.args[0]
        assert event.event_kind == "message.edited"
        assert event.payload == {"body": "Edited body"}
        assert event.source_native_ref.native_message_id.endswith(":item:30:edited:v12")
        await wait_until(lambda: adapter.state == "healthy" and not session.events)
    finally:
        await adapter.stop()


class SessionFailureVersions(NativeSession):
    """A session whose item-version lookups fail inside the session.

    A deadline or an unreadable result line raises ``SessionError`` out of
    ``session.call`` without a verified answer, in both ingress paths.
    """

    def __init__(self, config, rows=None, versions=None):
        super().__init__(config, rows, versions)
        self.fail_versions = True

    async def call(self, op, **args):
        if op == "item_versions" and self.fail_versions:
            raise SessionError("SimpleX native result line was unreadable")
        return await super().call(op, **args)


async def test_session_failure_degrades_the_edit_and_keeps_the_owner(config, context):
    """A session failure on the item-version lookup stays retryable.

    No verified answer means no event and no seal: live ingress degrades
    that one edit while the session survives, startup defers the row
    instead of aborting, and the edit recovers once the lookup answers.
    """
    ctx, _ = context
    session = SessionFailureVersions(config)
    adapter = SimplexChatAdapter(config, session_factory=lambda _: session)
    await adapter.start(ctx)
    try:
        session.incoming(item(7))
        await wait_until(lambda: ctx.admit_inbound.await_count == 1)
        session.incoming(edited_item(7))
        await wait_until(lambda: adapter.state == "degraded")
        assert ctx.admit_inbound.await_count == 1
        assert not adapter.inbox.mutation_seen("group:1", 7, "edited:v7")
        # The native owner survived the failed lookup.
        assert not session.closed
        assert session.started
        # Once the lookup answers, the still-pending record admits.
        session.fail_versions = False
        session.versions[7] = [
            version(7, "Hello <SimpleX> & 世界"),
            version(12, "Edited body"),
        ]
        await wait_until(lambda: ctx.admit_inbound.await_count == 2)
        await wait_until(lambda: adapter.state == "healthy")
        assert ctx.admit_inbound.call_args.args[
            0
        ].source_native_ref.native_message_id.endswith(":item:7:edited:v12")
        assert adapter.inbox.mutation_seen("group:1", 7, "edited:v12")
    finally:
        await adapter.stop()
    # Startup takes the same deferral instead of aborting.
    ctx.admit_inbound.reset_mock()
    failing = SessionFailureVersions(config, [edited_item(10)])
    second = SimplexChatAdapter(config, session_factory=lambda _: failing)
    await second.start(ctx)
    try:
        assert not ctx.admit_inbound.called
        assert not second.inbox.mutation_seen("group:1", 10, "edited:v10")
        assert not failing.closed
        assert second.state == "healthy"
    finally:
        await second.stop()
    # The deferred row recovers once the lookup verifies.
    ctx.admit_inbound.reset_mock()
    rows = [edited_item(10)]
    versions = {
        10: [version(10, "Hello <SimpleX> & 世界"), version(42, "Offline edit")]
    }
    third = SimplexChatAdapter(
        config, session_factory=lambda _: NativeSession(config, rows, versions)
    )
    await third.start(ctx)
    try:
        assert ctx.admit_inbound.await_count == 1
        assert third.inbox.mutation_seen("group:1", 10, "edited:v42")
    finally:
        await third.stop()


async def test_failed_recovery_admission_retries_the_original_revision(config, context):
    """A failed admission persists the resolved revision across restarts.

    If admission of recovered v42 fails, the resolution survives the
    failed startup: the next restart retries v42 under its original UUID
    even though the native store has gained v50, and only a later restart
    recovers v50 as its own distinct revision.
    """
    ctx, _ = context
    first = SimplexChatAdapter(
        config, session_factory=lambda _: NativeSession(config, [item(10)])
    )
    await first.start(ctx)
    await first.stop()
    ctx.admit_inbound.side_effect = RuntimeError("admission refused")
    rows = [edited_item(10)]
    versions = {
        10: [version(10, "Hello <SimpleX> & 世界"), version(42, "Offline edit")]
    }
    second = SimplexChatAdapter(
        config, session_factory=lambda _: NativeSession(config, rows, versions)
    )
    with pytest.raises(RuntimeError, match="admission refused"):
        await second.start(ctx)
    # The resolution persisted before the failed attempt; the failed
    # startup closed the adapter's own ledger, so read it through a fresh
    # handle.
    ledger = InboxLedger(Path(config.state_dir) / "inbox.sqlite", "profile-uuid")
    try:
        pending = ledger.pending_edit("group:1", 10)
        assert pending is not None
        assert pending[0] == 42
        assert pending[1]["msgContent"]["text"] == "Offline edit"
    finally:
        ledger.close()
    # The native store gains v50 before the next startup.
    ctx.admit_inbound.side_effect = None
    ctx.admit_inbound.reset_mock()
    versions[10].append(version(50, "Newer edit"))
    third = SimplexChatAdapter(
        config, session_factory=lambda _: NativeSession(config, rows, versions)
    )
    await third.start(ctx)
    try:
        # The pending admission seals v42 first; the just-sealed item then
        # re-resolves in the same pass, so v50 admits behind it without
        # waiting for another restart.
        assert ctx.admit_inbound.await_count == 2
        first_call, second_call = ctx.admit_inbound.call_args_list[:2]
        assert first_call.args[0].payload == {"body": "Offline edit"}
        assert first_call.args[0].source_native_ref.native_message_id.endswith(
            ":item:10:edited:v42"
        )
        assert second_call.args[0].payload == {"body": "Newer edit"}
        assert second_call.args[0].source_native_ref.native_message_id.endswith(
            ":item:10:edited:v50"
        )
        assert third.inbox.mutation_seen("group:1", 10, "edited:v42")
        assert third.inbox.mutation_seen("group:1", 10, "edited:v50")
        assert third.inbox.pending_edit("group:1", 10) is None
    finally:
        await third.stop()
    # Both seals hold: a further restart admits nothing.
    ctx.admit_inbound.reset_mock()
    fourth = SimplexChatAdapter(
        config, session_factory=lambda _: NativeSession(config, rows, versions)
    )
    await fourth.start(ctx)
    try:
        assert not ctx.admit_inbound.called
    finally:
        await fourth.stop()


async def test_pending_seal_releases_a_newer_revision_in_the_same_restart(
    config, context
):
    """A restart with pending v7 while native holds v8 admits both events.

    The replay admits the durable resolution v7 and seals it with its page;
    the just-sealed item then re-resolves once in the same pass, so the
    newer unsealed v8 admits behind it — v7 then v8 — instead of waiting
    for another restart.
    """
    ctx, _ = context
    first = SimplexChatAdapter(
        config, session_factory=lambda _: NativeSession(config, [item(5)])
    )
    await first.start(ctx)
    await first.stop()
    # The offline edit resolves v7 and persists its pending row, but the
    # admission fails and the startup aborts.
    ctx.admit_inbound.side_effect = RuntimeError("admission refused")
    rows = [edited_item(5)]
    versions = {5: [version(5, "Hello <SimpleX> & 世界"), version(7, "First edit")]}
    second = SimplexChatAdapter(
        config, session_factory=lambda _: NativeSession(config, rows, versions)
    )
    with pytest.raises(RuntimeError, match="admission refused"):
        await second.start(ctx)
    # The native store gains v8 before the next startup.
    ctx.admit_inbound.side_effect = None
    ctx.admit_inbound.reset_mock()
    versions[5].append(version(8, "Second edit"))
    third = SimplexChatAdapter(
        config, session_factory=lambda _: NativeSession(config, rows, versions)
    )
    await third.start(ctx)
    try:
        assert ctx.admit_inbound.await_count == 2
        first_call, second_call = ctx.admit_inbound.call_args_list[:2]
        assert first_call.args[0].payload == {"body": "First edit"}
        assert first_call.args[0].source_native_ref.native_message_id.endswith(
            ":item:5:edited:v7"
        )
        assert second_call.args[0].payload == {"body": "Second edit"}
        assert second_call.args[0].source_native_ref.native_message_id.endswith(
            ":item:5:edited:v8"
        )
        assert third.inbox.mutation_seen("group:1", 5, "edited:v7")
        assert third.inbox.mutation_seen("group:1", 5, "edited:v8")
        assert third.inbox.pending_edit("group:1", 5) is None
    finally:
        await third.stop()


async def test_restart_over_a_sealed_pending_row_admits_the_next_revision(
    config, context
):
    """A pending row whose stored revision is sealed cannot trap the item.

    A duplicate replay of an already-sealed revision could persist a pending
    row for it; a restart over such a row drops it and resolves afresh, so
    a newer unsealed revision admits instead of dropping forever at the
    revision guard.
    """
    ctx, _ = context
    session = NativeSession(config)
    adapter = SimplexChatAdapter(config, session_factory=lambda _: session)
    await adapter.start(ctx)
    try:
        session.incoming(item(7))
        await wait_until(lambda: ctx.admit_inbound.await_count == 1)
        session.versions[7] = [
            version(7, "Hello <SimpleX> & 世界"),
            version(12, "Edited body"),
        ]
        session.incoming(edited_item(7))
        await wait_until(lambda: ctx.admit_inbound.await_count == 2)
        assert adapter.inbox.mutation_seen("group:1", 7, "edited:v12")
    finally:
        await adapter.stop()
    ctx.admit_inbound.reset_mock()
    # Pre-poison: a pending row for the already-sealed revision, the shape
    # a pre-fix duplicate replay left behind.
    ledger = InboxLedger(Path(config.state_dir) / "inbox.sqlite", "profile-uuid")
    try:
        ledger.pending_edit_put("group:1", 7, 12, version(12, "Edited body"))
    finally:
        ledger.close()
    rows = [edited_item(7)]
    versions = {
        7: [
            version(7, "Hello <SimpleX> & 世界"),
            version(12, "Edited body"),
            version(16, "Newer body"),
        ]
    }
    second = SimplexChatAdapter(
        config, session_factory=lambda _: NativeSession(config, rows, versions)
    )
    await second.start(ctx)
    try:
        assert ctx.admit_inbound.await_count == 1
        call = ctx.admit_inbound.call_args_list[0]
        assert call.args[0].payload == {"body": "Newer body"}
        assert call.args[0].source_native_ref.native_message_id.endswith(
            ":item:7:edited:v16"
        )
        assert second.inbox.pending_edit("group:1", 7) is None
        assert second.inbox.mutation_seen("group:1", 7, "edited:v16")
    finally:
        await second.stop()


async def test_unverified_recovery_lookup_defers_without_aborting_startup(
    config, context
):
    """Startup tolerates an unverified recovery lookup and retries next restart."""
    ctx, _ = context
    first = SimplexChatAdapter(
        config, session_factory=lambda _: NativeSession(config, [item(10)])
    )
    await first.start(ctx)
    await first.stop()
    ctx.admit_inbound.reset_mock()
    restart = NativeSession(config, [edited_item(10)])
    restart.versions[10] = None
    second = SimplexChatAdapter(config, session_factory=lambda _: restart)
    await second.start(ctx)
    try:
        assert not ctx.admit_inbound.called
        assert not second.inbox.mutation_seen("group:1", 10, "edited:v10")
        assert second.state == "healthy"
    finally:
        await second.stop()
    # The row stayed unsealed, so a later restart admits it once it verifies.
    ctx.admit_inbound.reset_mock()
    resolved = NativeSession(config, [edited_item(10)])
    resolved.versions[10] = [
        version(10, "Hello <SimpleX> & 世界"),
        version(42, "Offline edit"),
    ]
    third = SimplexChatAdapter(config, session_factory=lambda _: resolved)
    await third.start(ctx)
    try:
        assert ctx.admit_inbound.await_count == 1
        assert ctx.admit_inbound.call_args.args[0].payload == {"body": "Offline edit"}
        assert third.inbox.mutation_seen("group:1", 10, "edited:v42")
    finally:
        await third.stop()


async def test_baseline_seals_mutation_revisions_and_first_restart_admits_nothing(
    config, context
):
    """Baseline suppression must not leak the mutation history to restart #1."""
    ctx, checkpoints = context
    rows = [item(10), edited_item(11), deleted_item(12)]
    first = SimplexChatAdapter(
        config, session_factory=lambda _: NativeSession(config, rows)
    )
    await first.start(ctx)
    assert not ctx.admit_inbound.called
    assert first.inbox.contains("group:1", 10)
    assert first.inbox.mutation_seen("group:1", 11, "edited:v11")
    assert first.inbox.mutation_seen("group:1", 12, "deleted")
    await first.stop()
    ctx.admit_inbound.reset_mock()
    second = SimplexChatAdapter(
        config, session_factory=lambda _: NativeSession(config, rows)
    )
    await second.start(ctx)
    try:
        assert not ctx.admit_inbound.called
        assert second.recovery_deletion_skips == 0
        assert checkpoints["simplexchat:1:group:1"].cursor == "initialized"
    finally:
        await second.stop()


def prechange_inbox(config, checkpoints, items, created=()):
    """Seed the ledger and checkpoint a pre-mutation deployment leaves.

    ``created`` seeds created-admission evidence for items whose
    ``message.created`` admitted under the current code while the
    channel's mutation boundary stayed deferred — the one pre-boundary
    state whose moderation deletions pass the attribution gate.
    """
    state_dir = Path(config.state_dir)
    state_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    inbox = InboxLedger(state_dir / "inbox.sqlite", "profile-uuid")
    inbox.admitted_many("group:1", items)
    for created_item in created:
        inbox.admitted("group:1", created_item, created=True)
    inbox.initialize("group:1")
    inbox.close()
    checkpoints["simplexchat:1:group:1"] = SimpleNamespace(
        cursor="initialized",
        metadata_json=json.dumps(
            {"profile_id": "profile-uuid", "mode": "retained_ids_v1"}
        ),
    )


async def test_upgrade_boundary_seals_prechange_edits_and_admits_post_boundary_edits(
    config, context
):
    """A pre-mutation checkpoint's history is the boundary, not new input.

    An existing retained_ids_v1 inbox can hold an item already edited when
    the conversation was first baselined. Its upgrade start seals the
    revision the history already carries instead of submitting it — an
    empty mutation table is no evidence that the edit is new — while an
    edit made after the boundary replays under its resolved revision.
    """
    ctx, checkpoints = context
    # A pre-change deployment: baseline and processed IDs exist, the
    # mutation ledger does not, and item 10 was edited before that
    # baseline. Item 12 was created live under the old code.
    prechange_inbox(config, checkpoints, [10, 12])
    rows = [edited_item(10), item(12)]
    versions = {
        10: [version(10, "Hello <SimpleX> & 世界"), version(11, "Baseline edit")]
    }
    adapter = SimplexChatAdapter(
        config, session_factory=lambda _: NativeSession(config, rows, versions)
    )
    await adapter.start(ctx)
    try:
        # The pre-baseline edit seals at the boundary; nothing submits.
        assert not ctx.admit_inbound.called
        assert adapter.inbox.mutation_seen("group:1", 10, "edited:v11")
        assert adapter.inbox.mutation_boundary("group:1")
    finally:
        await adapter.stop()
    # An edit made after the boundary is new: restart discovery submits it
    # exactly once under its resolved revision, and the boundary-sealed
    # edit stays silent.
    ctx.admit_inbound.reset_mock()
    rows = [edited_item(10), edited_item(12)]
    versions = {
        10: [version(10, "Hello <SimpleX> & 世界"), version(11, "Baseline edit")],
        12: [
            version(12, "Hello <SimpleX> & 世界"),
            version(50, "Post-boundary edit"),
        ],
    }
    second = SimplexChatAdapter(
        config, session_factory=lambda _: NativeSession(config, rows, versions)
    )
    await second.start(ctx)
    try:
        assert ctx.admit_inbound.await_count == 1
        call = ctx.admit_inbound.call_args_list[0]
        assert call.args[0].event_kind == "message.edited"
        assert call.args[0].payload == {"body": "Post-boundary edit"}
        assert call.args[0].source_native_ref.native_message_id.endswith(
            ":item:12:edited:v50"
        )
    finally:
        await second.stop()


async def test_upgrade_boundary_skips_sealing_an_item_with_a_pending_edit(
    config, context
):
    """Pending admissions take precedence over boundary sealing.

    An upgrade start whose lookup deferred, followed by a live edit whose
    admission failed, leaves a pending resolution on an item whose revision
    the boundary pass would otherwise seal. Sealing it would strand the
    durable resolution at the replay's revision guard forever, so the pass
    skips the item without a native lookup: the boundary closes without its
    seal and the next restart's discovery admits the pending resolution.
    """
    ctx, checkpoints = context
    prechange_inbox(config, checkpoints, [10, 12])
    rows = [item(10), edited_item(12)]
    # Restart #1: the upgrade lookup for item 12 is unverified, so the
    # boundary stays open while live ingress already runs.
    session = NativeSession(
        config, rows, versions={10: [version(10, "Hello <SimpleX> & 世界")], 12: None}
    )
    adapter = SimplexChatAdapter(config, session_factory=lambda _: session)
    await adapter.start(ctx)
    try:
        assert not adapter.inbox.mutation_boundary("group:1")
        # The live edit resolves and persists its pending row, but its
        # admission fails and the loop degrades.
        session.versions[12] = [
            version(12, "Hello <SimpleX> & 世界"),
            version(50, "Post-boundary edit"),
        ]
        ctx.admit_inbound.side_effect = RuntimeError("storage unavailable")
        session.incoming(edited_item(12))
        await wait_until(lambda: adapter.admission_failures > 0)
        assert adapter.inbox.pending_edit("group:1", 12) is not None
    finally:
        await adapter.stop()
    # Restart #2: the boundary pass skips the pending item instead of
    # sealing edited:v50, and the boundary closes.
    ctx.admit_inbound.side_effect = None
    ctx.admit_inbound.reset_mock()
    versions = {
        10: [version(10, "Hello <SimpleX> & 世界")],
        12: [
            version(12, "Hello <SimpleX> & 世界"),
            version(50, "Post-boundary edit"),
        ],
    }
    second_session = NativeSession(config, [item(10), edited_item(12)], versions)
    second = SimplexChatAdapter(config, session_factory=lambda _: second_session)
    await second.start(ctx)
    try:
        assert not ctx.admit_inbound.called
        assert not any(op == "item_versions" for op, _ in second_session.calls)
        assert second.inbox.mutation_boundary("group:1")
        assert not second.inbox.mutation_seen("group:1", 12, "edited:v50")
        assert second.inbox.pending_edit("group:1", 12) is not None
    finally:
        await second.stop()
    # Restart #3: discovery re-enters the row and the pending resolution
    # admits before the seal lands.
    ctx.admit_inbound.reset_mock()
    third = SimplexChatAdapter(
        config,
        session_factory=lambda _: NativeSession(
            config, [item(10), edited_item(12)], versions
        ),
    )
    await third.start(ctx)
    try:
        assert ctx.admit_inbound.await_count == 1
        call = ctx.admit_inbound.call_args_list[0]
        assert call.args[0].event_kind == "message.edited"
        assert call.args[0].payload == {"body": "Post-boundary edit"}
        assert call.args[0].source_native_ref.native_message_id.endswith(
            ":item:12:edited:v50"
        )
        assert third.inbox.mutation_seen("group:1", 12, "edited:v50")
        assert third.inbox.pending_edit("group:1", 12) is None
    finally:
        await third.stop()


async def test_upgrade_boundary_admits_unseen_created_rows_and_seals_mutations(
    config, context
):
    """The upgrade start recovers unseen created rows; its page seals.

    A pre-mutation checkpoint's retained-ID ledger records everything the
    old deployment scanned, so a created row it never admitted arrived
    after its last pass and is new input even under the boundary. The
    page's mutations stay sealed boundary state — a moderation whose
    attribution gate accepts seals without an event exactly like a
    first-use baseline, and the plain deletion keeps its evidence skip.
    """
    ctx, checkpoints = context
    # Item 20's created event admitted under the current code while the
    # boundary stayed deferred, so its moderation is attributable.
    prechange_inbox(config, checkpoints, [10, 20], created=(20,))
    rows = [
        edited_item(10),
        item(30),
        deleted_item(20, deleted_type="moderated", deleted_by="remote-member"),
        deleted_item(40),
    ]
    versions = {
        10: [version(10, "Hello <SimpleX> & 世界"), version(11, "Baseline edit")]
    }
    adapter = SimplexChatAdapter(
        config, session_factory=lambda _: NativeSession(config, rows, versions)
    )
    await adapter.start(ctx)
    try:
        assert ctx.admit_inbound.await_count == 1
        call = ctx.admit_inbound.call_args_list[0]
        assert call.args[0].event_kind == "message.created"
        assert call.args[1] == "recovered"
        assert call.args[0].source_native_ref.native_message_id.endswith(":item:30")
        assert adapter.inbox.contains("group:1", 30)
        assert adapter.inbox.created_seen("group:1", 30)
        # The recoverable moderation and the plain deletion seal without
        # admitting; the pre-boundary edit seals like the baseline.
        assert adapter.inbox.mutation_seen("group:1", 20, "deleted")
        assert adapter.inbox.mutation_seen("group:1", 40, "deleted")
        assert adapter.inbox.mutation_seen("group:1", 10, "edited:v11")
        assert adapter.recovery_deletion_skips == 1
        assert adapter.inbox.mutation_boundary("group:1")
    finally:
        await adapter.stop()
    # A further restart stays silent: the recovered row is retained and
    # the page's mutations are sealed.
    ctx.admit_inbound.reset_mock()
    second = SimplexChatAdapter(
        config, session_factory=lambda _: NativeSession(config, rows, versions)
    )
    await second.start(ctx)
    try:
        assert not ctx.admit_inbound.called
        assert second.recovery_deletion_skips == 0
    finally:
        await second.stop()


async def test_upgrade_replay_carries_the_created_decision_across_an_edit(
    config, context
):
    """The upgrade pass's created decision survives an edit-between-reads.

    The walk schedules an unseen created row; if the native controller
    edits the item before the replay re-read, the now-edit-shaped row
    resolves its newest body and admits as the created message the walk
    scheduled instead of being skipped while the boundary closes.
    """
    ctx, checkpoints = context
    # A pre-mutation deployment: the next start is the upgrade pass.
    prechange_inbox(config, checkpoints, [10])
    rows = [edited_item(10), item(200)]

    class EditBetweenReads(NativeSession):
        """Serve the item created-shaped once, edit-shaped afterwards."""

        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            self.none_reads = 0

        async def call(self, op, **args):
            result = await super().call(op, **args)
            if op == "history" and not args.get("before"):
                self.none_reads += 1
                if self.none_reads > 1:
                    items = result.get("chatItems", [])
                    for index, row in enumerate(items):
                        if row["meta"]["itemId"] == 200:
                            items[index] = edited_item(200)
            return result

    versions = {
        10: [version(10, "Hello <SimpleX> & 世界"), version(11, "Baseline edit")]
    }
    session = EditBetweenReads(config, rows, versions)
    session.versions[200] = [version(9, "Carried body")]
    adapter = SimplexChatAdapter(config, session_factory=lambda _: session)
    await adapter.start(ctx)
    try:
        assert ctx.admit_inbound.await_count == 1
        call = ctx.admit_inbound.call_args_list[0]
        assert call.args[0].event_kind == "message.created"
        assert call.args[1] == "recovered"
        # The carried body comes from the resolved version row and the
        # event keeps the created identity.
        assert call.args[0].payload == {"body": "Carried body"}
        assert call.args[0].source_native_ref.native_message_id.endswith(":item:200")
        assert adapter.inbox.contains("group:1", 200)
        assert adapter.inbox.created_seen("group:1", 200)
        # The boundary closed; the resolved revision stayed unsealed for
        # its own edit-shaped replay.
        assert adapter.inbox.mutation_boundary("group:1")
        assert not adapter.inbox.mutation_seen("group:1", 200, "edited:v9")
    finally:
        await adapter.stop()
    # The resolved edit replays once under its revision on a later
    # restart: discovery sees the row edit-shaped and the item admitted.
    ctx.admit_inbound.reset_mock()
    again_session = NativeSession(
        config,
        [edited_item(10), edited_item(200)],
        {**versions, 200: [version(9, "Carried body")]},
    )
    again = SimplexChatAdapter(config, session_factory=lambda _: again_session)
    await again.start(ctx)
    try:
        assert ctx.admit_inbound.await_count == 1
        call = ctx.admit_inbound.call_args_list[0]
        assert call.args[0].event_kind == "message.edited"
        assert call.args[0].payload == {"body": "Carried body"}
        assert call.args[0].source_native_ref.native_message_id.endswith(
            ":item:200:edited:v9"
        )
        assert again.inbox.mutation_seen("group:1", 200, "edited:v9")
    finally:
        await again.stop()


async def test_unverified_first_use_baseline_defers_the_edit_and_admits_others(
    config, context
):
    """A first-use baseline tolerates an unverified edit lookup.

    The item id is already among the baseline's admitted IDs and the
    revision stays unsealed, so the boundary contract leaves the row for
    the next discovery instead of aborting the first start.
    """
    ctx, _ = context
    rows = [item(10), edited_item(11), item(12)]
    session = NativeSession(config, rows)
    session.versions[11] = None
    adapter = SimplexChatAdapter(config, session_factory=lambda _: session)
    await adapter.start(ctx)
    try:
        assert not ctx.admit_inbound.called
        assert adapter.inbox.contains("group:1", 10)
        assert adapter.inbox.contains("group:1", 11)
        assert adapter.inbox.contains("group:1", 12)
        assert not adapter.inbox.mutation_seen("group:1", 11, "edited:v11")
        assert adapter.inbox.mutation_boundary("group:1")
    finally:
        await adapter.stop()
    # The deferred row admits once the lookup verifies on a later restart.
    ctx.admit_inbound.reset_mock()
    versions = {11: [version(11, "Hello <SimpleX> & 世界"), version(42, "Later edit")]}
    second = SimplexChatAdapter(
        config, session_factory=lambda _: NativeSession(config, rows, versions)
    )
    await second.start(ctx)
    try:
        assert ctx.admit_inbound.await_count == 1
        call = ctx.admit_inbound.call_args_list[0]
        assert call.args[0].event_kind == "message.edited"
        assert call.args[1] == "recovered"
        assert call.args[0].payload == {"body": "Later edit"}
        assert call.args[0].source_native_ref.native_message_id.endswith(
            ":item:11:edited:v42"
        )
        assert second.inbox.mutation_seen("group:1", 11, "edited:v42")
    finally:
        await second.stop()


async def test_mutations_after_baseline_admit_exactly_once_on_restart(config, context):
    """Post-baseline mutations stay recoverable under the sealed baseline."""
    ctx, _ = context
    first = SimplexChatAdapter(
        config, session_factory=lambda _: NativeSession(config, [item(10)])
    )
    await first.start(ctx)
    await first.stop()
    # An edit landing offline after the baseline resolves a higher version
    # id and admits exactly once.
    ctx.admit_inbound.reset_mock()
    rows = [edited_item(10, updated_at="2026-12-18T00:00:00Z")]
    versions = {
        10: [version(10, "Hello <SimpleX> & 世界"), version(42, "Offline edit")]
    }
    session = NativeSession(config, rows, versions)
    second = SimplexChatAdapter(config, session_factory=lambda _: session)
    await second.start(ctx)
    try:
        assert ctx.admit_inbound.await_count == 1
        call = ctx.admit_inbound.call_args_list[0]
        assert call.args[0].payload == {"body": "Offline edit"}
        assert call.args[0].source_native_ref.native_message_id.endswith(
            ":item:10:edited:v42"
        )
        assert second.inbox.mutation_seen("group:1", 10, "edited:v42")
        # A live created admission joins the created-admission ledger.
        session.incoming(item(20))
        await wait_until(lambda: ctx.admit_inbound.await_count == 2)
    finally:
        await second.stop()
    # A moderated deletion by another member is attributable and admits
    # once for the live-admitted item; the baselined item's created never
    # reached core, so its moderation skips and seals instead.
    ctx.admit_inbound.reset_mock()
    moderated = [
        deleted_item(10, deleted_type="moderated", deleted_by="remote-member"),
        deleted_item(20, deleted_type="moderated", deleted_by="remote-member"),
    ]
    third = SimplexChatAdapter(
        config, session_factory=lambda _: NativeSession(config, moderated)
    )
    await third.start(ctx)
    try:
        assert ctx.admit_inbound.await_count == 1
        call = ctx.admit_inbound.call_args_list[0]
        assert call.args[0].event_kind == "message.deleted"
        assert call.args[0].source_native_ref.native_message_id.endswith(
            ":item:20:deleted"
        )
        assert third.recovery_deletion_skips == 1
        assert third.inbox.mutation_seen("group:1", 10, "deleted")
        assert third.inbox.mutation_seen("group:1", 20, "deleted")
    finally:
        await third.stop()
    # Both replays stay idempotent across a further restart.
    ctx.admit_inbound.reset_mock()
    fourth = SimplexChatAdapter(
        config, session_factory=lambda _: NativeSession(config, moderated)
    )
    await fourth.start(ctx)
    try:
        assert not ctx.admit_inbound.called
    finally:
        await fourth.stop()


async def test_baseline_edit_with_an_absent_item_does_not_fail_startup(config, context):
    """An unresolvable baseline lookup defers; startup and restarts survive."""
    ctx, _ = context
    rows = [edited_item(11)]
    session = NativeSession(config, rows)
    session.versions[11] = {"outcome": "absent"}
    adapter = SimplexChatAdapter(config, session_factory=lambda _: session)
    await adapter.start(ctx)
    try:
        assert not ctx.admit_inbound.called
        assert adapter.absent_edit_drops == 1
        assert not adapter.inbox.mutation_seen("group:1", 11, "edited:v11")
    finally:
        await adapter.stop()
    # The unsealed edit row re-enters restart discovery and drops again.
    ctx.admit_inbound.reset_mock()
    restart = NativeSession(config, rows)
    restart.versions[11] = {"outcome": "absent"}
    second = SimplexChatAdapter(config, session_factory=lambda _: restart)
    await second.start(ctx)
    try:
        assert not ctx.admit_inbound.called
        assert second.absent_edit_drops == 1
    finally:
        await second.stop()


async def test_second_edit_with_higher_version_admits_once_under_a_new_uuid(
    config, context
):
    ctx, _ = context
    session = NativeSession(config)
    adapter = SimplexChatAdapter(config, session_factory=lambda _: session)
    await adapter.start(ctx)
    try:
        session.incoming(item(7))
        await wait_until(lambda: ctx.admit_inbound.await_count == 1)
        session.versions[7] = [
            version(7, "Hello <SimpleX> & 世界"),
            version(12, "Edited body"),
        ]
        session.incoming(edited_item(7))
        await wait_until(lambda: ctx.admit_inbound.await_count == 2)
        first = ctx.admit_inbound.call_args.args[0]
        session.versions[7] = [
            version(7, "Hello <SimpleX> & 世界"),
            version(12, "Edited body"),
            version(15, "Second body"),
        ]
        session.incoming(edited_item(7, text="Second body"))
        await wait_until(lambda: ctx.admit_inbound.await_count == 3)
        second = ctx.admit_inbound.call_args.args[0]
        assert second.event_kind == "message.edited"
        assert second.payload == {"body": "Second body"}
        assert second.event_id != first.event_id
        assert second.source_native_ref.native_message_id.endswith(":item:7:edited:v15")
        assert adapter.inbox.mutation_seen("group:1", 7, "edited:v15")
        # Replaying the sealed revision admits nothing further; the next
        # admission is the unrelated created item that proves the ordering.
        session.incoming(
            edited_item(7, text="Second body", updated_at="2026-12-18T00:00:00Z")
        )
        session.incoming(item(9))
        await wait_until(lambda: ctx.admit_inbound.await_count == 4)
        assert ctx.admit_inbound.call_args.args[0].event_kind == "message.created"
        # A duplicate replay of the sealed revision persists no pending row:
        # the resolution's guard drops it before the durable write, so the
        # next live edit resolves afresh and admits.
        assert adapter.inbox.pending_edit("group:1", 7) is None
        session.versions[7].append(version(16, "Third body"))
        session.incoming(edited_item(7, text="Third body"))
        await wait_until(lambda: ctx.admit_inbound.await_count == 5)
        assert ctx.admit_inbound.call_args.args[0].payload == {"body": "Third body"}
        assert ctx.admit_inbound.call_args.args[
            0
        ].source_native_ref.native_message_id.endswith(":item:7:edited:v16")
        assert adapter.inbox.mutation_seen("group:1", 7, "edited:v16")
    finally:
        await adapter.stop()


async def test_restart_admits_offline_edits_to_admitted_items_once(config, context):
    """Discovery compares an admitted item's version id against the ledger."""
    ctx, _ = context
    first = SimplexChatAdapter(
        config, session_factory=lambda _: NativeSession(config, [item(10)])
    )
    await first.start(ctx)
    await first.stop()
    # The admitted item is edited while the adapter is offline: the history
    # row now carries the edit marker and native versions gained a higher id.
    rows = [edited_item(10, updated_at="2026-12-18T00:00:00Z")]
    versions = {
        10: [version(10, "Hello <SimpleX> & 世界"), version(42, "Offline edit")]
    }
    ctx.admit_inbound.reset_mock()
    second = SimplexChatAdapter(
        config, session_factory=lambda _: NativeSession(config, rows, versions)
    )
    await second.start(ctx)
    try:
        assert ctx.admit_inbound.await_count == 1
        call = ctx.admit_inbound.call_args_list[0]
        assert call.args[0].event_kind == "message.edited"
        assert call.args[1] == "recovered"
        assert call.args[0].payload == {"body": "Offline edit"}
        assert call.args[0].source_native_ref.native_message_id.endswith(
            ":item:10:edited:v42"
        )
        assert second.inbox.mutation_seen("group:1", 10, "edited:v42")
    finally:
        await second.stop()
    # The same replay across another restart stays idempotent.
    ctx.admit_inbound.reset_mock()
    third = SimplexChatAdapter(
        config, session_factory=lambda _: NativeSession(config, rows, versions)
    )
    await third.start(ctx)
    try:
        assert not ctx.admit_inbound.called
    finally:
        await third.stop()


async def test_restart_skips_unattributable_deleted_rows_and_records_the_skip(
    config, context
):
    """History cannot attribute a plain deletion, so recovery fabricates none."""
    ctx, _ = context
    first = SimplexChatAdapter(
        config, session_factory=lambda _: NativeSession(config, [item(10)])
    )
    await first.start(ctx)
    await first.stop()
    # The admitted item is deleted while the adapter is offline: the history
    # row now carries the marked post-state, but a plain deleted row carries
    # no actor — a local hide and a remote delete are indistinguishable.
    ctx.admit_inbound.reset_mock()
    session = NativeSession(config, [deleted_item(10)])
    second = SimplexChatAdapter(config, session_factory=lambda _: session)
    await second.start(ctx)
    try:
        assert not ctx.admit_inbound.called
        assert second.recovery_deletion_skips == 1
        assert second.inbox.mutation_seen("group:1", 10, "deleted")
        # The live byUser=False path is unchanged: a marked toChatItem still
        # admits message.deleted.
        session.incoming(deleted_item(11))
        await wait_until(lambda: ctx.admit_inbound.await_count == 1)
        event = ctx.admit_inbound.call_args.args[0]
        assert event.event_kind == "message.deleted"
        assert ctx.admit_inbound.call_args.args[1] == "live"
        assert event.source_native_ref.native_message_id.endswith(":item:11:deleted")
    finally:
        await second.stop()
    # The skip is sealed: a further restart stays silent and does not re-count.
    ctx.admit_inbound.reset_mock()
    third = SimplexChatAdapter(
        config, session_factory=lambda _: NativeSession(config, [deleted_item(10)])
    )
    await third.start(ctx)
    try:
        assert not ctx.admit_inbound.called
        assert third.recovery_deletion_skips == 0
    finally:
        await third.stop()


async def test_plain_deletion_drops_the_pending_edit_with_evidence(config, context):
    """An unattributable deletion retires the item's pending edit.

    The admitted-deletion retirement covers deletion rows the history
    cannot attribute too: the stranded row neither survives to retry a body
    the deleted item can no longer carry, nor drops silently — the drop is
    counted and surfaced in diagnostics.
    """
    ctx, _ = context
    first = SimplexChatAdapter(
        config, session_factory=lambda _: NativeSession(config, [item(10)])
    )
    await first.start(ctx)
    await first.stop()
    # The offline edit resolves v42 and persists its pending row; the
    # admission fails and the startup aborts.
    ctx.admit_inbound.side_effect = RuntimeError("admission refused")
    rows = [edited_item(10)]
    versions = {
        10: [version(10, "Hello <SimpleX> & 世界"), version(42, "Offline edit")]
    }
    second = SimplexChatAdapter(
        config, session_factory=lambda _: NativeSession(config, rows, versions)
    )
    with pytest.raises(RuntimeError, match="admission refused"):
        await second.start(ctx)
    ledger = InboxLedger(Path(config.state_dir) / "inbox.sqlite", "profile-uuid")
    try:
        assert ledger.pending_edit("group:1", 10) is not None
    finally:
        ledger.close()
    # The item is plain-deleted while offline: the unattributable history
    # row drops the pending edit with evidence instead of stranding it.
    ctx.admit_inbound.side_effect = None
    ctx.admit_inbound.reset_mock()
    third = SimplexChatAdapter(
        config, session_factory=lambda _: NativeSession(config, [deleted_item(10)])
    )
    await third.start(ctx)
    try:
        assert not ctx.admit_inbound.called
        assert third.recovery_deletion_skips == 1
        assert third.pending_edit_drops == 1
        assert third.diagnostics()["pending_edit_drops"] == 1
        assert third.inbox.pending_edit("group:1", 10) is None
        assert third.inbox.mutation_seen("group:1", 10, "deleted")
    finally:
        await third.stop()
    # The drop is terminal: a further restart stays silent and recounts
    # nothing.
    ctx.admit_inbound.reset_mock()
    fourth = SimplexChatAdapter(
        config, session_factory=lambda _: NativeSession(config, [deleted_item(10)])
    )
    await fourth.start(ctx)
    try:
        assert not ctx.admit_inbound.called
        assert fourth.recovery_deletion_skips == 0
        assert fourth.pending_edit_drops == 0
    finally:
        await fourth.stop()


async def test_moderation_deletion_drops_the_pending_edit_with_evidence(
    config, context
):
    """A recovered moderation deletion retires the pending edit with evidence.

    The admitted-deletion retirement keeps dropping the unadmitted edit
    when the moderation recovers, and the loss is counted and logged like
    the unattributable forms instead of retiring silently.
    """
    ctx, _ = context
    session = NativeSession(config)
    adapter = SimplexChatAdapter(config, session_factory=lambda _: session)
    await adapter.start(ctx)
    try:
        # The created event admits, so the item carries the prior-visibility
        # evidence the moderation guard requires.
        session.incoming(item(10))
        await wait_until(lambda: ctx.admit_inbound.await_count == 1)
    finally:
        await adapter.stop()
    ctx.admit_inbound.side_effect = RuntimeError("admission refused")
    rows = [edited_item(10)]
    versions = {
        10: [version(10, "Hello <SimpleX> & 世界"), version(42, "Offline edit")]
    }
    second = SimplexChatAdapter(
        config, session_factory=lambda _: NativeSession(config, rows, versions)
    )
    with pytest.raises(RuntimeError, match="admission refused"):
        await second.start(ctx)
    ctx.admit_inbound.side_effect = None
    ctx.admit_inbound.reset_mock()
    # A moderation deletion by another member recovers; the pending edit
    # drops with evidence instead of surviving the deleted item.
    deleted = deleted_item(10, deleted_type="moderated", deleted_by="remote-member")
    third = SimplexChatAdapter(
        config, session_factory=lambda _: NativeSession(config, [deleted])
    )
    await third.start(ctx)
    try:
        assert ctx.admit_inbound.await_count == 1
        call = ctx.admit_inbound.call_args_list[0]
        assert call.args[0].event_kind == "message.deleted"
        assert call.args[1] == "recovered"
        assert third.recovery_deletion_skips == 0
        assert third.pending_edit_drops == 1
        assert third.inbox.pending_edit("group:1", 10) is None
        assert third.inbox.mutation_seen("group:1", 10, "deleted")
    finally:
        await third.stop()


async def test_moderated_deletions_by_another_member_recover_exactly_once(
    config, context
):
    """Moderation names its actor, so a remote moderator's deletion recovers."""
    ctx, _ = context
    session = NativeSession(config)
    adapter = SimplexChatAdapter(config, session_factory=lambda _: session)
    await adapter.start(ctx)
    try:
        # The created event admitted to core, so the item carries the
        # prior-visibility evidence the recovery guard requires.
        session.incoming(item(10))
        await wait_until(lambda: ctx.admit_inbound.await_count == 1)
    finally:
        await adapter.stop()
    ctx.admit_inbound.reset_mock()
    rows = [deleted_item(10, deleted_type="moderated", deleted_by="remote-member")]
    second = SimplexChatAdapter(
        config, session_factory=lambda _: NativeSession(config, rows)
    )
    await second.start(ctx)
    try:
        assert ctx.admit_inbound.await_count == 1
        call = ctx.admit_inbound.call_args_list[0]
        assert call.args[0].event_kind == "message.deleted"
        assert call.args[1] == "recovered"
        assert call.args[0].source_native_ref.native_message_id.endswith(
            ":item:10:deleted"
        )
        assert second.recovery_deletion_skips == 0
        assert second.inbox.mutation_seen("group:1", 10, "deleted")
    finally:
        await second.stop()
    # The same replay across another restart stays idempotent.
    ctx.admit_inbound.reset_mock()
    third = SimplexChatAdapter(
        config, session_factory=lambda _: NativeSession(config, rows)
    )
    await third.start(ctx)
    try:
        assert not ctx.admit_inbound.called
    finally:
        await third.stop()


async def test_moderation_recovery_requires_prior_admission(config, context):
    """Only created-admission evidence recovers a moderation deletion.

    The pinned client stores moderation-at-arrival rows too: the item is
    created already marked (Subscriber.hs applyModeration creates the row
    marked when full delete is disabled and rewrites it to the moderated
    content when enabled), and its history shape is indistinguishable
    from a later moderation of a visible item. The created-admission
    ledger — not the processed-ID ledger — proves prior visibility: a
    text item whose message.created admitted to core recovers, while a
    codec-excluded arrival (recorded as a processed ID without a created
    admission, like a link preview) and a baseline-suppressed item
    fabricate no deletion. The recovered row keeps the full-delete
    moderation rewrite shape, rcvModerated content under the marker.
    """
    ctx, _ = context
    # Item 20 baselines at first use: processed, but its created never
    # reached core, so it carries no created admission.
    session = NativeSession(config, [item(20)])
    adapter = SimplexChatAdapter(config, session_factory=lambda _: session)
    await adapter.start(ctx)
    try:
        # Item 10 admits as a created text event; item 30 is a
        # codec-excluded arrival recorded as a processed ID only.
        session.incoming(item(10))
        await wait_until(lambda: ctx.admit_inbound.await_count == 1)
        session.incoming(item(30, file={"fileId": 3}))
        await wait_until(lambda: not session.events)
        assert ctx.admit_inbound.await_count == 1
        assert adapter.inbox.contains("group:1", 30)
        assert not adapter.inbox.created_seen("group:1", 30)
        assert not adapter.inbox.created_seen("group:1", 20)
        assert adapter.inbox.created_seen("group:1", 10)
    finally:
        await adapter.stop()
    ctx.admit_inbound.reset_mock()
    rewrite = deleted_item(10, deleted_type="moderated", deleted_by="remote-member")
    rewrite["content"] = {"type": "rcvModerated"}
    rows = [
        rewrite,
        deleted_item(20, deleted_type="moderated", deleted_by="remote-member"),
        deleted_item(30, deleted_type="moderated", deleted_by="remote-member"),
    ]
    second = SimplexChatAdapter(
        config, session_factory=lambda _: NativeSession(config, rows)
    )
    await second.start(ctx)
    try:
        # Only item 10's moderation recovers; item 30's excluded arrival
        # and item 20's baseline suppression fabricate nothing.
        assert ctx.admit_inbound.await_count == 1
        call = ctx.admit_inbound.call_args_list[0]
        assert call.args[0].event_kind == "message.deleted"
        assert call.args[1] == "recovered"
        assert call.args[0].source_native_ref.native_message_id.endswith(
            ":item:10:deleted"
        )
        assert second.recovery_deletion_skips == 2
        for item_id in (10, 20, 30):
            assert second.inbox.mutation_seen("group:1", item_id, "deleted")
    finally:
        await second.stop()
    # The skip seals: a further restart stays silent about both items.
    ctx.admit_inbound.reset_mock()
    third = SimplexChatAdapter(
        config, session_factory=lambda _: NativeSession(config, rows)
    )
    await third.start(ctx)
    try:
        assert not ctx.admit_inbound.called
        assert third.recovery_deletion_skips == 0
    finally:
        await third.stop()


async def test_moderation_by_the_local_member_stays_unattributable(config, context):
    """A moderation row naming this profile's own member is not recovered."""
    ctx, _ = context
    session = NativeSession(config)
    adapter = SimplexChatAdapter(config, session_factory=lambda _: session)
    await adapter.start(ctx)
    try:
        session.incoming(item(10))
        await wait_until(lambda: ctx.admit_inbound.await_count == 1)
    finally:
        await adapter.stop()
    ctx.admit_inbound.reset_mock()
    second = SimplexChatAdapter(
        config,
        session_factory=lambda _: NativeSession(
            config,
            [deleted_item(10, deleted_type="moderated", deleted_by="local-member")],
        ),
    )
    await second.start(ctx)
    try:
        assert not ctx.admit_inbound.called
        assert second.recovery_deletion_skips == 1
    finally:
        await second.stop()


async def test_hard_deletes_without_post_state_stay_unrecoverable(config, context):
    """A hard-deleted history row never classifies as a mutation.

    Discovery classifies rows the history still carries; a full hard
    delete leaves empty history, so there is no row to re-enter, no
    mutation to seal, and no deletion to fabricate. A full-delete
    moderation rewrite is the different case: the marked rcvModerated row
    keeps its actor attribution, and for an item whose created never
    reached core it skips and seals like the unattributable ones.
    """
    ctx, _ = context
    first = SimplexChatAdapter(
        config, session_factory=lambda _: NativeSession(config, [item(10)])
    )
    await first.start(ctx)
    await first.stop()
    # Hard deletion: the native row is gone — discovery walks empty history.
    ctx.admit_inbound.reset_mock()
    second = SimplexChatAdapter(
        config, session_factory=lambda _: NativeSession(config, [])
    )
    await second.start(ctx)
    try:
        assert not ctx.admit_inbound.called
        assert second.inbox.contains("group:1", 10)
        assert not second.inbox.mutation_seen("group:1", 10, "deleted")
        assert second.recovery_deletion_skips == 0
    finally:
        await second.stop()
    # The moderation rewrite: rcvModerated content under a moderated
    # marker with a remote actor. Prior visibility is unproven for the
    # baselined item, so the rewrite skips and seals instead of recovering.
    ctx.admit_inbound.reset_mock()
    rewrite = deleted_item(10, deleted_type="moderated", deleted_by="remote-member")
    rewrite["content"] = {"type": "rcvModerated"}
    third = SimplexChatAdapter(
        config, session_factory=lambda _: NativeSession(config, [rewrite])
    )
    await third.start(ctx)
    try:
        assert not ctx.admit_inbound.called
        assert third.recovery_deletion_skips == 1
        assert third.inbox.mutation_seen("group:1", 10, "deleted")
    finally:
        await third.stop()


async def test_malformed_live_event_fails_closed(config, context):
    session = NativeSession(config)
    adapter = SimplexChatAdapter(config, session_factory=lambda _: session)
    await adapter.start(context[0])
    session.events.append({"chatInfo": {}, "chatItem": None})
    session.wake.set()
    await wait_until(lambda: adapter.state == "failed")
    assert session.closed
    await adapter.stop()


async def test_new_attempt_cannot_repeat_a_previously_confirmed_outbox(config, context):
    session = NativeSession(config)
    adapter = SimplexChatAdapter(config, session_factory=lambda _: session)
    await adapter.start(context[0])
    try:
        await adapter.deliver(rendered(attempt()))
        with pytest.raises(AdapterPermanentError):
            await adapter.deliver(rendered(attempt(2)))
        assert len(session.sent) == 1
    finally:
        await adapter.stop()


async def test_checkpoint_with_missing_inbox_refuses_to_discard_history(
    config, context
):
    ctx, checkpoints = context
    checkpoints["simplexchat:1:group:1"] = SimpleNamespace(
        cursor="initialized",
        metadata_json=json.dumps(
            {"profile_id": "profile-uuid", "mode": "retained_ids_v1"}
        ),
    )
    session = NativeSession(config, [item(11)])
    adapter = SimplexChatAdapter(config, session_factory=lambda _: session)
    with pytest.raises(AdapterPermanentError, match="inbox differs"):
        await adapter.start(ctx)
    assert session.closed
    assert not ctx.admit_inbound.called


async def test_recovery_replays_missed_pages_oldest_first(config, context):
    ctx, _ = context
    baseline = SimplexChatAdapter(
        config, session_factory=lambda _: NativeSession(config, [item(1)])
    )
    await baseline.start(ctx)
    await baseline.stop()

    # Every page is sorted by timestamp but pages arrive newest first. IDs
    # need not be monotonic with timestamp (the oldest late item has ID 500).
    rows = [item(1), item(500)] + [item(n) for n in range(2, 132)]
    session = NativeSession(config, rows)
    adapter = SimplexChatAdapter(config, session_factory=lambda _: session)
    await adapter.start(ctx)
    try:
        ids = [
            int(call.args[0].source_native_ref.native_message_id.rsplit(":", 1)[-1])
            for call in ctx.admit_inbound.await_args_list
        ]
        assert ids == [500, *range(2, 132)]
        assert all(
            call.args[1] == "recovered" for call in ctx.admit_inbound.await_args_list
        )
    finally:
        await adapter.stop()


async def test_stalled_contained_lookup_releases_the_handoff_reservation(
    config,
    context,
):
    """A send refused behind a stalled contained lookup releases cleanly.

    The session refuses non-contained commands while a retired lookup's
    late reply is still possible; deliver sees the pre-write refusal,
    releases the reservation, and the same attempt retries once the
    worker's serial loop is free again.
    """
    from medre.core.contracts.adapter import AdapterSendError

    from medre.adapters.simplexchat.session import SessionUnavailable

    stalled = True

    class StalledLookup(NativeSession):
        async def call(self, op, **kwargs):
            if stalled and op in {"send", "quote_target"}:
                raise SessionUnavailable(
                    "SimpleX session awaits a contained command's late reply"
                )
            return await super().call(op, **kwargs)

    session = StalledLookup(config)
    adapter = SimplexChatAdapter(config, session_factory=lambda _: session)
    await adapter.start(context[0])
    try:
        with pytest.raises(AdapterSendError, match="before send"):
            await adapter.deliver(rendered(attempt()))
        # The refusal preceded submission, so no reservation stranded.
        assert (
            adapter.ledger.db.execute("SELECT COUNT(*) FROM handoffs").fetchone()[0]
            == 0
        )
        assert not session.sent
        stalled = False
        result = await adapter.deliver(rendered(attempt()))
        assert result.confirmation_level == "local_queue"
        assert len(session.sent) == 1
    finally:
        await adapter.stop()


async def test_not_ready_is_retryable_and_does_not_reserve(config, context):
    from medre.core.contracts.adapter import AdapterSendError

    adapter = SimplexChatAdapter(
        config, session_factory=lambda _: NativeSession(config)
    )
    with pytest.raises(AdapterSendError, match="not available"):
        await adapter.deliver(rendered(attempt()))


async def test_unavailable_before_write_releases_handoff_reservation(config, context):
    from medre.core.contracts.adapter import AdapterSendError

    from medre.adapters.simplexchat.session import SessionUnavailable

    class PrewriteFailure(NativeSession):
        fail_before_write = True

        async def call(self, op, **kwargs):
            if op == "send" and self.fail_before_write:
                self.fail_before_write = False
                raise SessionUnavailable("SimpleX session is unavailable")
            return await super().call(op, **kwargs)

    session = PrewriteFailure(config)
    adapter = SimplexChatAdapter(config, session_factory=lambda _: session)
    await adapter.start(context[0])
    try:
        with pytest.raises(AdapterSendError, match="before send"):
            await adapter.deliver(rendered(attempt()))
        assert (
            adapter.ledger.db.execute("SELECT COUNT(*) FROM handoffs").fetchone()[0]
            == 0
        )
        result = await adapter.deliver(rendered(attempt()))
        assert result.confirmation_level == "local_queue"
        assert len(session.sent) == 1
    finally:
        await adapter.stop()


def test_release_cannot_remove_confirmed_reservation(config):
    from pathlib import Path

    from medre.adapters.simplexchat.state import HandoffLedger

    ledger = HandoffLedger(Path(config.state_dir) / "handoffs.sqlite")
    try:
        assert ledger.reserve(attempt(), "group:1", "hello") == (True, None)
        ledger.accepted(attempt(), "native:1")
        ledger.release(attempt())
        assert ledger.reserve(attempt(), "group:1", "hello") == (False, "native:1")
    finally:
        ledger.close()


async def test_recovery_rereads_bounded_pages_in_oldest_first_order(config, context):
    ctx, _ = context
    session = NativeSession(config, [item(1)])
    adapter = SimplexChatAdapter(config, session_factory=lambda _: session)
    await adapter.start(ctx)
    await adapter.stop()
    session = NativeSession(config, [item(n) for n in range(1, 150)])
    adapter = SimplexChatAdapter(config, session_factory=lambda _: session)
    await adapter.start(ctx)
    try:
        observed = [
            int(call.args[0].source_native_ref.native_message_id.rsplit(":", 1)[-1])
            for call in ctx.admit_inbound.call_args_list
        ]
        assert observed == list(range(2, 150))
        pages = [args for op, args in session.calls if op == "history"]
        assert len(pages) == 6
        assert all(args["count"] == 64 for args in pages)
    finally:
        await adapter.stop()


def test_accepted_simplex_attempt_survives_renderer_upgrade_without_duplicate_send(
    config,
):
    """Retained native acceptance wins over changed text for the same attempt."""
    from pathlib import Path

    from medre.adapters.simplexchat.state import HandoffLedger

    ledger = HandoffLedger(Path(config.state_dir) / "upgrade-handoffs.sqlite")
    try:
        original = attempt()
        assert ledger.reserve(original, "group:1", "old body") == (True, None)
        # The result may have reached SimpleX before a renderer was upgraded.
        with pytest.raises(ValueError, match="changed"):
            ledger.reserve(original, "group:1", "new body")
        ledger.accepted(original, "native:confirmed")
        assert ledger.reserve(original, "group:1", "new body") == (
            False,
            "native:confirmed",
        )
        assert ledger.db.execute("SELECT COUNT(*) FROM handoffs").fetchone()[0] == 1
        with pytest.raises(ValueError, match="changed"):
            ledger.reserve(original, "contact:1", "new body")
        with pytest.raises(ValueError, match="changed"):
            ledger.reserve(replace(original, source="retry"), "group:1", "new body")
    finally:
        ledger.close()


async def test_replay_rereads_reapply_the_deletion_gate(config, context):
    """Work applied between the two reads cannot fabricate a deletion.

    The controller can mark a row deleted between the discovery read that
    schedules a page and the replay re-read of the same page. The re-read
    re-classifies under the same attribution gate: an actorless marker
    skips and seals, a moderation of a previously admitted item recovers,
    and the unrelated unseen row still admits.
    """
    ctx, _ = context
    session = NativeSession(config)
    adapter = SimplexChatAdapter(config, session_factory=lambda _: session)
    await adapter.start(ctx)
    try:
        session.incoming(item(10))
        session.incoming(item(11))
        await wait_until(lambda: ctx.admit_inbound.await_count == 2)
    finally:
        await adapter.stop()
    ctx.admit_inbound.reset_mock()

    class RereadMutation(NativeSession):
        """The replay re-read sees the controller's queued work applied."""

        def __init__(self, config, rows, reread_rows):
            super().__init__(config, rows)
            self.reread_rows = reread_rows
            self.reads = 0

        async def call(self, op, **args):
            if op == "history":
                self.reads += 1
                if self.reads == 2:
                    self.rows = self.reread_rows
            return await super().call(op, **args)

    rows = [item(10), item(11), item(20)]
    reread = [
        deleted_item(10),
        deleted_item(11, deleted_type="moderated", deleted_by="remote-member"),
        item(20),
    ]
    second = SimplexChatAdapter(
        config,
        session_factory=lambda _: RereadMutation(config, rows, reread),
    )
    await second.start(ctx)
    try:
        # Only item 11's attributed moderation and item 20's created
        # event admit; item 10's actorless marker fabricates nothing.
        assert ctx.admit_inbound.await_count == 2
        kinds = [call.args[0].event_kind for call in ctx.admit_inbound.call_args_list]
        assert kinds == ["message.deleted", "message.created"]
        assert (
            ctx.admit_inbound.call_args_list[0]
            .args[0]
            .source_native_ref.native_message_id.endswith(":item:11:deleted")
        )
        assert ctx.admit_inbound.call_args_list[0].args[1] == "recovered"
        assert second.recovery_deletion_skips == 1
        assert second.inbox.mutation_seen("group:1", 10, "deleted")
        assert second.inbox.mutation_seen("group:1", 11, "deleted")
    finally:
        await second.stop()


async def test_reused_native_handoff_preserves_original_wire_request(config, context):
    """Renderer changes cannot replace accepted bytes or manufacture another send."""
    ctx, _ = context
    session = NativeSession(config)
    adapter = SimplexChatAdapter(config, session_factory=lambda _: session)
    await adapter.start(ctx)
    try:
        old_payload = {"text": "old body", "chat_type": "group", "chat_id": 1}
        first = await adapter.deliver(rendered(attempt(), payload=old_payload))
        stored = adapter.ledger.db.execute("SELECT request FROM handoffs").fetchone()[0]
        new_payload = {**old_payload, "text": "new body"}
        reused = await adapter.deliver(rendered(attempt(), payload=new_payload))
        assert reused.native_message_id == first.native_message_id
        assert reused.confirmation_level == "local_queue"
        assert "Reused" in reused.note
        assert len(session.sent) == 1
        assert session.sent[0]["text"] == "old body"
        assert (
            adapter.ledger.db.execute("SELECT request FROM handoffs").fetchone()[0]
            == stored
        )
    finally:
        await adapter.stop()

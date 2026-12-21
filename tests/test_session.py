"""Exercise real process ownership with an SDK boundary stub."""

import asyncio
from dataclasses import replace

import pytest

from medre.adapters.simplexchat.session import SessionError, SimplexChatSession
from medre.adapters.simplexchat.state import ProfileLease


@pytest.fixture
def stub_sdk(tmp_path, monkeypatch):
    path = tmp_path / "sdk"
    path.mkdir()
    (path / "simplex_chat.py").write_text("""
import asyncio
import os
class MigrationConfirmation:
    YES_UP = 1
class SqliteDb:
    def __init__(self, prefix, key):
        self.key = key
class ChatApi:
    started = False
    ITEM_DELAY = float(os.environ.get("STUB_ITEM_DELAY", "0"))
    ITEM_PAD = int(os.environ.get("STUB_ITEM_PAD", "0"))
    @classmethod
    async def init(cls, db, confirm):
        cls._log_path = os.environ.get("STUB_COMMAND_LOG")
        if db.key == 'hang':
            await asyncio.Event().wait()
        if db.key == 'bad-user':
            cls.uid = 2
        else:
            cls.uid = 1
        return cls()
    async def send_chat_cmd(self, command):
        log_path = getattr(ChatApi, "_log_path", None)
        if log_path:
            with open(log_path, "a") as handle:
                handle.write(command + "\\n")
        if "item info" in command:
            # The item lookup is steerable for the containment tests: the
            # first reply can lag past the command deadline, and the reply
            # row can exceed the session reader's line limit. The version
            # row mirrors the requested item id and the padding applies
            # once, so a late or oversized reply cannot pass for a later
            # lookup's own.
            if ChatApi.ITEM_DELAY:
                await asyncio.sleep(ChatApi.ITEM_DELAY)
                ChatApi.ITEM_DELAY = 0.0
            item_id = int(command.rsplit(" ", 1)[1])
            row = {
                "chatItemVersionId": item_id,
                "msgContent": {"type": "text", "text": "body"},
            }
            if ChatApi.ITEM_PAD:
                row["pad"] = "x" * ChatApi.ITEM_PAD
                ChatApi.ITEM_PAD = 0
            return {
                "type": "chatItemInfo",
                "user": {"userId": 1},
                "chatItem": {
                    "chatInfo": {"type": "group", "groupInfo": {"groupId": 1}},
                    "chatItem": {
                        "meta": {"itemId": item_id},
                        "content": {"type": "rcvMsgContent"},
                    },
                },
                "chatItemInfo": {"itemVersions": [row]},
            }
        return {"type": "chatStarted" if "start" in command else "chatStopped"}
    async def api_get_active_user(self):
        return {'userId': self.uid}
    async def start_chat(self):
        self.started = True
    async def stop_chat(self):
        self.started = False
    async def close(self):
        pass
    async def recv_chat_event(self, **kwargs):
        await asyncio.Event().wait()
    async def api_list_groups(self, user):
        await asyncio.Event().wait()
""")
    monkeypatch.setenv("PYTHONPATH", str(path))


async def test_reply_consumed_before_retirement_never_blocks_the_session(config):
    """A reply line that races the caller's cancellation is not re-registered.

    Cancellation schedules the caller's resumption, so the reader can
    consume a cancelled-but-still-pending command's reply before the
    retirement handler runs. That command must not join ``late_awaits``:
    no second reply can arrive, and every later non-contained call would
    refuse until shutdown.
    """
    session = SimplexChatSession(config)
    try:
        command = "a" * 32
        future = asyncio.get_running_loop().create_future()
        future.cancel()
        session.pending[command] = future
        # The reader consumes the reply inside the race window.
        session._consume_result_line(
            command, {"kind": "result", "id": command, "result": True}
        )
        # The caller's retirement handler runs afterwards.
        session._retire_contained(command, future)
        assert command not in session.late_awaits
        # The lost-line path marks the same race: a lost frame naming a
        # cancelled-but-pending command answers it too.
        command2 = "b" * 32
        future2 = asyncio.get_running_loop().create_future()
        future2.cancel()
        session.pending[command2] = future2
        session._lose_result_line(
            b'{"kind":"result","id":"' + command2.encode() + b'","error":"x"}'
        )
        session._retire_contained(command2, future2)
        assert command2 not in session.late_awaits
        # An unconsumed cancellation still registers the late await.
        command3 = "c" * 32
        future3 = asyncio.get_running_loop().create_future()
        future3.cancel()
        session._retire_contained(command3, future3)
        assert command3 in session.late_awaits
    finally:
        await session.stop()


async def test_command_deadline_reaps_process_and_releases_lease(config, stub_sdk):
    session = SimplexChatSession(replace(config, command_timeout_seconds=0.05))
    await session.start()
    process = session.process
    with pytest.raises(SessionError, match="uncertain"):
        await session.call("groups")
    assert process.returncode is not None
    ProfileLease(config.database_prefix).close()
    await session.stop()


async def test_oversized_result_line_fails_the_call_and_keeps_the_session(
    config, stub_sdk, monkeypatch
):
    """A result line past the reader limit fails one call, not the session.

    The reply is more than twice the reader limit, so the drain loops
    across overruns: the reader discards exactly the scanned prefix, fails
    the in-flight command recoverably once, and keeps reading until the
    frame's newline — the worker survives and the next command's result
    still dispatches. No response-size cap or paging exists in the pinned
    SDK's ``/_get item info`` surface, so the reader containment is the
    boundary for every reply, with one exception recorded 2026-12-19: the
    worker shapes the itemVersions reply to the newest version row alone.
    """
    monkeypatch.setenv("STUB_ITEM_PAD", str(9 * 1024 * 1024))
    session = SimplexChatSession(config)
    await session.start()
    process = session.process
    try:
        with pytest.raises(SessionError, match="unreadable"):
            await session.call("item_versions", chat_type="group", chat_id=1, item_id=5)
        assert process.returncode is None
        assert not session.failed
        # The surviving reader still serves the session's later commands.
        assert await session.call("start") is True
        assert process.returncode is None
    finally:
        # A failed assertion must not leak the live worker or its profile
        # lease; stopping releases both.
        await session.stop()


async def test_contained_lookup_deadline_ignores_the_late_reply_and_keeps_the_session(
    config, stub_sdk, monkeypatch
):
    """A read-only lookup deadline retires its id without stopping the owner.

    The item-versions lookup is idempotent, so its deadline raises
    outcome-uncertain with the pending future popped: the late reply finds
    no matching id and is ignored, the retry succeeds on the same session
    and later events drain. A genuine disconnect still stops the loop for
    every command.
    """
    from conftest import wait_until

    monkeypatch.setenv("STUB_ITEM_DELAY", "1.5")
    session = SimplexChatSession(replace(config, command_timeout_seconds=1.0))
    await session.start()
    process = session.process
    try:
        with pytest.raises(SessionError, match="uncertain"):
            await session.call(
                "item_versions",
                chat_type="group",
                chat_id=1,
                item_id=5,
                contained_deadline=True,
            )
        assert process.returncode is None
        assert not session.failed
        # The worker answers the first command after its deadline; the
        # retired id makes that late line a no-op and the retry resolves
        # with its own row, whose version differs from the late one's.
        result = await session.call(
            "item_versions",
            chat_type="group",
            chat_id=1,
            item_id=6,
            contained_deadline=True,
        )
        assert result["outcome"] == "verified"
        assert result["version"]["chatItemVersionId"] == 6
        await wait_until(lambda: not session.pending)
        # The surviving reader still drains native events.
        assert await session.call("events") == []
        # A genuine disconnect still stops the loop.
        process.kill()
        await process.wait()
        await wait_until(lambda: session.failed)
        with pytest.raises(SessionError, match="unavailable"):
            await session.call("events")
    finally:
        await session.stop()


async def test_oversized_late_reply_drops_only_the_retired_id(
    config, stub_sdk, monkeypatch
):
    """An oversized reply for an expired lookup answers no live command.

    The retired lookup's reply both arrives late and exceeds the reader
    limit while the next lookup is still in flight: the frame prefix
    names the retired id, so no in-flight future fails, the worker
    survives, and the next lookup resolves from its own unpadded reply
    instead of inheriting the lost frame's failure.
    """
    from conftest import wait_until

    monkeypatch.setenv("STUB_ITEM_DELAY", "1.5")
    monkeypatch.setenv("STUB_ITEM_PAD", str(9 * 1024 * 1024))
    session = SimplexChatSession(replace(config, command_timeout_seconds=1.0))
    await session.start()
    process = session.process
    try:
        with pytest.raises(SessionError, match="uncertain"):
            await session.call(
                "item_versions",
                chat_type="group",
                chat_id=1,
                item_id=5,
                contained_deadline=True,
            )
        assert process.returncode is None
        assert not session.failed
        # The retry is still pending when the oversized late reply for the
        # retired id arrives; the id correlation drops that frame without
        # failing it, and the retry resolves from its own reply.
        result = await session.call(
            "item_versions",
            chat_type="group",
            chat_id=1,
            item_id=6,
            contained_deadline=True,
        )
        assert result["outcome"] == "verified"
        assert result["version"]["chatItemVersionId"] == 6
        assert "pad" not in result["version"]
        assert process.returncode is None
        assert not session.failed
        await wait_until(lambda: not session.pending)
        # The surviving reader still drains native events.
        assert await session.call("events") == []
    finally:
        await session.stop()


async def test_send_refused_while_contained_lookup_awaits_its_late_reply(
    config, stub_sdk, monkeypatch, tmp_path
):
    """Non-contained work refuses while a retired lookup's reply is due.

    The worker handles commands one at a time and the SDK read has no
    timeout, so a contained lookup deadline frees the session lock while
    the worker may still be blocked inside the native read. A command
    submitted there — a send whose deadline would then stop the owner and
    strand an uncertain handoff reservation — refuses before any bytes
    reach the worker instead, and the session serves commands again once
    the late reply lands.
    """
    from conftest import wait_until

    from medre.adapters.simplexchat.session import SessionUnavailable

    command_log = tmp_path / "commands.log"
    monkeypatch.setenv("STUB_COMMAND_LOG", str(command_log))
    monkeypatch.setenv("STUB_ITEM_DELAY", "1.5")
    session = SimplexChatSession(replace(config, command_timeout_seconds=1.0))
    await session.start()
    process = session.process
    try:
        with pytest.raises(SessionError, match="uncertain"):
            await session.call(
                "item_versions",
                chat_type="group",
                chat_id=1,
                item_id=5,
                contained_deadline=True,
            )
        assert process.returncode is None
        assert not session.failed
        assert session.late_awaits
        # The send refuses before submission — no native command bytes
        # carry it — so its handoff reservation could release cleanly.
        with pytest.raises(SessionUnavailable):
            await session.call("send", chat_type="group", chat_id=1, text="hello")
        # The worker's log proves the refusal preceded submission: only
        # the startup and the lookup commands reached the SDK.
        logged = command_log.read_text()
        assert "APISendMessages" not in logged
        assert "_get item info #1 5" in logged
        # The late reply lands, the serial loop is free, commands serve.
        await wait_until(lambda: not session.late_awaits)
        assert await session.call("events") == []
    finally:
        await session.stop()


async def test_unreadable_result_line_fails_only_the_id_it_names(config):
    """A corrupt envelope answers only the id its prefix carries.

    A line whose JSON cannot parse fails the one pending command the
    line's id names, recoverably; a corrupt line carrying no id answers
    nothing - no pending future fails and the surviving stream keeps
    dispatching well-formed results.
    """
    from types import SimpleNamespace
    from uuid import uuid4

    session = SimplexChatSession(config)
    stdout = asyncio.StreamReader()
    session.process = SimpleNamespace(stdout=stdout)
    loop = asyncio.get_running_loop()
    ready = loop.create_future()
    ready.set_result(1)
    session.ready = ready
    reader = asyncio.create_task(session._read())
    named, waiting = uuid4().hex, uuid4().hex
    first = loop.create_future()
    second = loop.create_future()
    session.pending[named] = first
    session.pending[waiting] = second
    try:
        stdout.feed_data(
            b'SXRPC {"kind":"result","id":"' + named.encode() + b'",broken\n'
        )
        with pytest.raises(SessionError, match="unreadable"):
            await first
        assert not second.done()
        assert not reader.done()
        stdout.feed_data(b"SXRPC not json at all\n")
        assert not second.done()
        stdout.feed_data(
            b'SXRPC {"kind":"result","id":"' + waiting.encode() + b'","result":7}\n'
        )
        assert await second == 7
        assert not reader.done()
    finally:
        stdout.feed_eof()
        await reader
    assert session.failed


async def test_result_record_without_payload_fails_one_command(config):
    """A result record with neither payload fails its command, not the loop.

    The reader keeps reading after the unreadable envelope: the matching
    future fails recoverably and a following well-formed result still
    dispatches.
    """
    from types import SimpleNamespace

    session = SimplexChatSession(config)
    stdout = asyncio.StreamReader()
    session.process = SimpleNamespace(stdout=stdout)
    loop = asyncio.get_running_loop()
    ready = loop.create_future()
    ready.set_result(1)
    session.ready = ready
    reader = asyncio.create_task(session._read())
    first = loop.create_future()
    second = loop.create_future()
    session.pending["one"] = first
    session.pending["two"] = second
    try:
        stdout.feed_data(b'SXRPC {"kind":"result","id":"one"}\n')
        with pytest.raises(SessionError, match="unreadable"):
            await first
        assert not reader.done()
        stdout.feed_data(b'SXRPC {"kind":"result","id":"two","result":[1]}\n')
        assert await second == [1]
        assert not reader.done()
    finally:
        stdout.feed_eof()
        await reader
    assert session.failed


async def test_startup_deadline_reaps_stalled_initialization(config, stub_sdk):
    session = SimplexChatSession(
        replace(config, database_key="hang", startup_timeout_seconds=0.2)
    )
    with pytest.raises(TimeoutError):
        await session.start()
    assert session.process.returncode is not None
    assert session.lease is None


async def test_wrong_active_user_fails_closed_and_releases_profile(config, stub_sdk):
    session = SimplexChatSession(replace(config, database_key="bad-user"))
    with pytest.raises(SessionError, match="active user"):
        await session.start()
    assert session.process.returncode is not None
    ProfileLease(config.database_prefix).close()


async def test_cancelled_call_terminates_native_owner(config, stub_sdk):
    session = SimplexChatSession(config)
    await session.start()
    call = asyncio.create_task(session.call("groups"))
    # Let the worker confirm receipt by observing the pending request.
    from conftest import wait_until

    await wait_until(lambda: bool(session.pending))
    call.cancel()
    with pytest.raises(asyncio.CancelledError):
        await call
    assert session.process.returncode is not None
    await session.stop()


async def test_cancelled_while_queued_on_the_lock_is_pre_write(config, stub_sdk):
    """A call cancelled before its request was written keeps the owner.

    The session lock queue is the only suspension point before the write,
    so a caller cancelled there receives the pre-write marker — still a
    cancellation for every handler — instead of the bare exception the
    post-write arm raises. The abort-on-uncertain stop must not run for
    command bytes that never existed.
    """
    from medre.adapters.simplexchat.session import PreWriteCancellation

    session = SimplexChatSession(config)
    await session.start()
    process = session.process
    try:
        async with session.lock:
            queued = asyncio.create_task(session.call("groups"))
            for _ in range(4):
                await asyncio.sleep(0)
            assert not queued.done()
            assert not session.failed
            queued.cancel()
            with pytest.raises(asyncio.CancelledError) as excinfo:
                await queued
            assert isinstance(excinfo.value, PreWriteCancellation)
        assert process.returncode is None
        assert not session.failed
        # The session stays usable: no abort ran, so the next call writes
        # and the worker answers it.
        reply = await asyncio.wait_for(session.call("start"), 1)
        assert reply is True
    finally:
        await session.stop()


async def test_outer_deadline_on_contained_call_keeps_the_owner(
    config, stub_sdk, monkeypatch
):
    """An outer ``wait_for`` expiring a contained call must not stop the worker.

    The attachment transfer path wraps its contained ``read_file`` lookup
    in its own policy deadline, so the session observes the cancellation
    as ``CancelledError`` rather than its own ``TimeoutError``. The
    containment must treat both alike — retire the pending id and keep
    the owned worker running — because stopping the owner there would
    leave one attachment timeout stalling every later event poll until
    restart. The caller's cancellation still propagates.
    """
    from conftest import wait_until

    monkeypatch.setenv("STUB_ITEM_DELAY", "1.5")
    session = SimplexChatSession(replace(config, command_timeout_seconds=5.0))
    await session.start()
    process = session.process
    try:
        call = asyncio.create_task(
            session.call(
                "item_versions",
                chat_type="group",
                chat_id=1,
                item_id=5,
                contained_deadline=True,
            )
        )
        await wait_until(lambda: bool(session.pending))
        # The outer deadline cancels the call mid-flight.
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(call, timeout=0.2)
        assert process.returncode is None
        assert not session.failed
        # The retired id waits out the worker's blocked native read; a
        # late reply retires it and commands serve again.
        assert session.late_awaits
        await wait_until(lambda: not session.late_awaits)
        assert await session.call("events") == []
    finally:
        await session.stop()


@pytest.mark.skipif(
    __import__("sys").platform == "win32", reason="POSIX process-group ownership"
)
async def test_shutdown_reaps_descendants_that_keep_stdout_open(
    config, stub_sdk, tmp_path, monkeypatch
):
    import os

    from medre.adapters.simplexchat import session as boundary

    monkeypatch.setattr(boundary, "_DRAIN_TIMEOUT", 1.0)
    module = tmp_path / "sdk" / "simplex_chat.py"
    source = module.read_text().replace(
        "        self.started = True",
        """        self.started = True
        import subprocess, sys
        child = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(60)'], stdin=subprocess.DEVNULL)
        from pathlib import Path
        Path(CHILD_PID).write_text(str(child.pid))""",
    )
    source = "CHILD_PID = " + repr(str(tmp_path / "child.pid")) + "\n" + source
    module.write_text(source)
    session = SimplexChatSession(config)
    await session.start()
    try:
        await session.call("start")
        child = int((tmp_path / "child.pid").read_text())
        assert os.getpgid(child) == session.process.pid
        # Close stdin and observe the leader's exit before stopping: with
        # the leader already reaped, stop() skips its graceful close and
        # never signals the group, so the descendant is still alive
        # holding stdout when the group is checked and the fenced outcome
        # below is observed rather than timed against stop's own close
        # deadline.
        from conftest import wait_until

        session.process.stdin.close()
        await wait_until(lambda: session.process.returncode is not None)
        with pytest.raises(SessionError, match="process group"):
            await asyncio.wait_for(session.stop(), 5)
        assert session.reader.done()
        assert session.process.returncode is not None
        with pytest.raises(RuntimeError, match="owned"):
            ProfileLease(config.database_prefix)
    finally:
        # Fixture cleanup kills the test-owned descendant by its known PID;
        # production deliberately never signals a reused group leader PID.
        if (tmp_path / "child.pid").exists():
            try:
                os.kill(int((tmp_path / "child.pid").read_text()), 9)
            except ProcessLookupError:
                pass
        if session.lease is not None:
            session.lease.close()


async def test_shutdown_deadline_includes_stdin_backpressure(
    config, stub_sdk, monkeypatch
):
    from conftest import wait_until

    from medre.adapters.simplexchat import session as boundary

    monkeypatch.setattr(boundary, "_STOP_TIMEOUT", 0.05)
    monkeypatch.setattr(boundary, "_DRAIN_TIMEOUT", 1.0)
    session = SimplexChatSession(config)
    await session.start()
    request = asyncio.create_task(session.call("groups"))
    try:
        await wait_until(lambda: bool(session.pending))
        session.process.stdin.write(b"x" * (1024 * 1024))
        await asyncio.wait_for(session.stop(), 5)
        assert session.process.returncode is not None
    finally:
        await session.stop()
        await asyncio.gather(request, return_exceptions=True)


async def test_reap_failure_retains_profile_until_confirmed_shutdown(
    config, monkeypatch
):
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    session = SimplexChatSession(config)
    session.lease = ProfileLease(config.database_prefix)
    session.process = SimpleNamespace(
        pid=999999999,
        returncode=None,
        stdin=SimpleNamespace(
            write=lambda _: None, drain=AsyncMock(), close=lambda: None
        ),
        wait=AsyncMock(side_effect=TimeoutError),
    )
    monkeypatch.setattr(session, "_kill_owned", lambda: None)
    with pytest.raises(TimeoutError):
        await session.stop()
    assert session.lease is not None
    assert session.failed and not session.closed
    with pytest.raises(RuntimeError, match="owned"):
        ProfileLease(config.database_prefix)
    session.process.returncode = 0
    await session.stop()
    assert session.lease is None and session.closed
    ProfileLease(config.database_prefix).close()

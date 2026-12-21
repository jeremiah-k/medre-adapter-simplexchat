"""Bound native calls and abort the owned process on uncertain outcomes."""

from __future__ import annotations

import asyncio
import json
import os
import re
import signal
import sys
from dataclasses import asdict
from typing import Any
from uuid import uuid4

from .config import SimplexChatConfig
from .state import ProfileLease

_STOP_TIMEOUT = 5.0
_DRAIN_TIMEOUT = 2.0
# The worker writes "kind" and "id" first in every result line, so a
# retained frame prefix names the command it answered.
_RESULT_ID = re.compile(rb'"id"\s*:\s*"([0-9a-f]{32})"')


class SessionError(RuntimeError):
    """Native session failure; the command may have reached the worker."""


class SessionUnavailable(SessionError):
    """A call refused before any command bytes reached the worker."""


class PreWriteCancellation(asyncio.CancelledError):
    """A cancelled call whose request bytes were never written.

    The worker never received the command, so a caller that had already
    reserved native state may release that reservation for a clean retry
    instead of the uncertain handoff path. The marker subclasses
    ``CancelledError``: every cancellation handler keeps catching it and
    task cancellation semantics are unchanged.
    """


class SimplexChatSession:
    def __init__(self, config: SimplexChatConfig) -> None:
        self.config = config
        self.process: asyncio.subprocess.Process | None = None
        self.reader: asyncio.Task[None] | None = None
        self.lease: ProfileLease | None = None
        self.ready: asyncio.Future[Any] | None = None
        self.pending: dict[str, asyncio.Future[Any]] = {}
        # Contained command ids whose late replies are still possible. The
        # worker handles commands one at a time with no timeout around the
        # native read, so a retired lookup can leave its read running
        # while this lock is free; new non-contained work refuses instead
        # of queueing behind it.
        self.late_awaits: set[str] = set()
        # Command ids whose result line already arrived — consumed by the
        # reader, possibly while the caller's cancellation was still being
        # delivered. The retirement handler consults this set so a command
        # whose reply no second line can ever deliver never registers as a
        # late await.
        self.answered: set[str] = set()
        self.wake = asyncio.Event()
        self.lock = asyncio.Lock()
        self.stop_lock = asyncio.Lock()
        self.start_lock = asyncio.Lock()
        self.closed = False
        self._native_reaped = False
        self.failed = False
        self.used = False

    async def start(self, *, create_name: str | None = None) -> None:
        # Shutdown cannot declare an unstarted session reaped while its
        # subprocess creation is still pending.
        try:
            async with self.start_lock:
                if self.used or self.closed or self.failed:
                    raise SessionError("SimpleX sessions cannot be reused")
                self.used = True
                self.lease = ProfileLease(self.config.database_prefix)
                ready = asyncio.get_running_loop().create_future()
                self.ready = ready
                environment = os.environ.copy()
                if self.config.native_cache_dir:
                    environment["XDG_CACHE_HOME"] = self.config.native_cache_dir
                if self.config.libs_dir:
                    environment["SIMPLEX_LIBS_DIR"] = self.config.libs_dir
                spawning = asyncio.create_task(
                    asyncio.create_subprocess_exec(
                        sys.executable,
                        "-m",
                        "medre.adapters.simplexchat.worker",
                        stdin=asyncio.subprocess.PIPE,
                        stdout=asyncio.subprocess.PIPE,
                        stderr=asyncio.subprocess.DEVNULL,
                        env=environment,
                        limit=4 * 1024 * 1024,
                        start_new_session=sys.platform != "win32",
                        pass_fds=(
                            (self.lease.guard_fd,)
                            if self.lease is not None
                            and self.lease.guard_fd is not None
                            else ()
                        ),
                    )
                )
                try:
                    process = await asyncio.shield(spawning)
                except asyncio.CancelledError:
                    # Repeated cancellation must not abandon a worker whose
                    # creation still owns the profile. Keep startup serialized
                    # until its handle can be recorded, then propagate cancellation.
                    while not spawning.done():
                        try:
                            await asyncio.shield(spawning)
                        except asyncio.CancelledError:
                            continue
                    self.process = spawning.result()
                    raise
                self.process = process
                self.reader = asyncio.create_task(self._read())
                stdin = process.stdin
                if stdin is None:
                    raise SessionUnavailable("SimpleX session is unavailable")
                async with asyncio.timeout(self.config.startup_timeout_seconds):
                    stdin.write(
                        (
                            json.dumps(
                                {**asdict(self.config), "create_name": create_name}
                            )
                            + "\n"
                        ).encode()
                    )
                    await stdin.drain()
                    user_id = await asyncio.shield(ready)
                if user_id != self.config.user_id:
                    raise SessionError(
                        "SimpleX active user differs from configured user_id; initialize or select the intended profile explicitly"
                    )
        except BaseException:
            await self.stop()
            raise

    async def _read(self) -> None:
        try:
            reader = self.process
            stdout = reader.stdout if reader is not None else None
            ready = self.ready
            if stdout is None or ready is None:
                raise SessionError("SimpleX session is unavailable")
            oversized = False
            while True:
                try:
                    line = await stdout.readuntil(b"\n")
                except asyncio.LimitOverrunError as exc:
                    # A result line longer than the reader limit never
                    # reached a command future. readuntil leaves the
                    # buffer intact, so exactly the scanned prefix is
                    # discarded and reading resumes inside the same frame.
                    # The prefix carries the command id, so the frame
                    # retires its own command once, an id the contained
                    # deadline already retired is dropped, and every line
                    # behind the frame's newline stays dispatchable.
                    prefix = await stdout.read(exc.consumed)
                    if not oversized:
                        self._lose_result_line(prefix)
                        oversized = True
                    continue
                except asyncio.IncompleteReadError:
                    break
                oversized = False
                if not line.startswith(b"SXRPC "):
                    continue
                try:
                    record = json.loads(line[6:])
                    kind = record["kind"]
                except (ValueError, KeyError, TypeError):
                    # One unreadable line must not fail the session: the
                    # worker is alive, so the line retires only the command
                    # its id names, recoverably, and the surviving stream
                    # keeps being read.
                    self._lose_result_line(line[6:])
                    continue
                if kind == "ready":
                    ready.set_result(record["user_id"])
                elif record["kind"] == "wake":
                    self.wake.set()
                elif record["kind"] == "result":
                    self._consume_result_line(record.get("id"), record)
                else:
                    raise SessionError("SimpleX native worker failed")
        except Exception:
            pass
        finally:
            self.failed = True
            for future in [self.ready, *self.pending.values()]:
                if future is not None and not future.done():
                    future.set_exception(
                        SessionError("SimpleX native worker disconnected")
                    )
            self.wake.set()

    def _lose_result_line(self, frame: bytes = b"") -> None:
        """Retire only the pending id the lost line answered, if any.

        The worker writes ``kind`` and ``id`` first in every result line,
        so the retained prefix carries the id even when the envelope is
        unreadable: the matching future surfaces a ``SessionError`` whose
        outcome is merely unread, not uncertain — no native stop follows,
        and the item-version lookup translates the failure into its
        retryable outcome. A frame answering an id the contained deadline
        already retired, or one carrying no id at all, answers nothing
        and is dropped without failing any other command or the session.
        """
        match = _RESULT_ID.search(frame)
        future = None
        if match is not None:
            command = match.group(1).decode("ascii")
            future = self.pending.get(command)
            # The lost frame named the id, so the worker's serial loop is
            # free again.
            self.late_awaits.discard(command)
            if future is not None:
                # The frame consumed the reply, whichever side of the
                # caller's cancellation this read lands on.
                self.answered.add(command)
        if future is not None and not future.done():
            future.set_exception(
                SessionError("SimpleX native result line was unreadable")
            )

    def _consume_result_line(self, command: Any, record: dict[str, Any]) -> None:
        """Dispatch one well-formed result line to the command it answers.

        A reply whose future is still pending answers it. A reply whose id
        the contained deadline already retired frees the worker's serial
        loop. And a reply that raced the caller's cancellation — the
        future was cancelled while still pending, before the retirement
        handler ran — is marked answered: cancellation schedules the
        caller's resumption, so the reader can consume the reply in that
        window, and the handler must not then register a command whose
        reply no second line can ever deliver.
        """
        future = self.pending.get(command) if isinstance(command, str) else None
        if future is not None and not future.done():
            self.answered.add(command)
            if "error" in record:
                future.set_exception(SessionError("SimpleX native command rejected"))
            elif "result" in record:
                future.set_result(record["result"])
            else:
                # A result record without either payload is one unreadable
                # reply, not a failed worker: the matching command fails
                # recoverably and the surviving stream keeps being read.
                future.set_exception(
                    SessionError("SimpleX native result line was unreadable")
                )
        elif isinstance(command, str):
            # A late reply for a retired contained command: the worker's
            # serial loop is free again.
            self.late_awaits.discard(command)
            if future is not None:
                # The future is cancelled but still pending: the reply
                # raced the caller's cancellation and was consumed here,
                # before retirement.
                self.answered.add(command)

    def _retire_contained(self, command: str, future: asyncio.Future[Any]) -> None:
        """Retire one contained command id whose outcome stayed uncertain.

        The retired id joins ``late_awaits`` until its reply is observed
        or lost — unless a reply line already consumed it between the
        caller's cancellation and this retirement, in which case
        registering it would refuse every later non-contained call until
        shutdown.
        """
        self.pending.pop(command, None)
        if command not in self.answered:
            self.late_awaits.add(command)

    async def call(
        self, operation: str, *, contained_deadline: bool = False, **args: Any
    ) -> Any:
        written = False
        try:
            async with self.lock:
                if (
                    self.failed
                    or self.process is None
                    or self.process.returncode is not None
                ):
                    raise SessionUnavailable("SimpleX session is unavailable")
                if self.late_awaits and not contained_deadline:
                    # A contained lookup retired its id and released this lock
                    # while the worker's serial command loop may still be
                    # blocked inside its native read. Non-contained work must
                    # not queue behind that read: a send that times out there
                    # would stop the owner and strand an uncertain handoff
                    # reservation a pre-write refusal releases cleanly
                    # instead.
                    raise SessionUnavailable(
                        "SimpleX session awaits a contained command's late reply"
                    )
                command = uuid4().hex
                future = asyncio.get_running_loop().create_future()
                self.pending[command] = future
                try:
                    async with asyncio.timeout(self.config.command_timeout_seconds):
                        stdin = self.process.stdin
                        if stdin is None:
                            raise SessionUnavailable("SimpleX session is unavailable")
                        stdin.write(
                            (
                                json.dumps(
                                    {"op": operation, "id": command, "args": args}
                                )
                                + "\n"
                            ).encode()
                        )
                        written = True
                        await stdin.drain()
                        return await future
                except (
                    TimeoutError,
                    asyncio.CancelledError,
                    BrokenPipeError,
                    ConnectionResetError,
                ) as exc:
                    if contained_deadline and isinstance(
                        exc, (TimeoutError, asyncio.CancelledError)
                    ):
                        # A contained deadline serves only read-only, idempotent
                        # lookups: a late answer cannot corrupt state, so the
                        # pending id retires and the owned worker keeps running
                        # for the retry. This covers both this call's own
                        # deadline and an outer ``wait_for`` cancelling the
                        # call — stopping the worker there would leave one
                        # attachment timeout stalling every later event poll
                        # until restart. The retired id joins ``late_awaits``
                        # through ``_retire_contained`` — unless its reply was
                        # already consumed (``answered``) — and stays there
                        # until the reply is observed or lost: the worker's
                        # serial command loop may still be blocked inside the
                        # native read, so new non-contained calls refuse before
                        # writing instead of queueing behind it. Every other
                        # operation and every transport failure keeps the
                        # abort-on-uncertain policy.
                        self._retire_contained(command, future)
                        if isinstance(exc, TimeoutError):
                            raise SessionError(
                                "SimpleX native command outcome is uncertain"
                            ) from None
                        task = asyncio.current_task()
                        if task is not None and task.cancelling():
                            # The caller cancelled this call: containment must
                            # not swallow the cancellation. The worker keeps
                            # running and the late reply retires the id.
                            raise
                        raise SessionError(
                            "SimpleX native command outcome is uncertain"
                        ) from None
                    await self.stop()
                    task = asyncio.current_task()
                    if task is None or task.cancelling():
                        raise
                    raise SessionError(
                        "SimpleX native command outcome is uncertain"
                    ) from None
                finally:
                    self.pending.pop(command, None)
                    self.answered.discard(command)
                    if not future.done():
                        future.cancel()
                    elif not future.cancelled():
                        future.exception()
        except asyncio.CancelledError:
            if written:
                raise
            # The lock queue is the only suspension point before the write,
            # so this arm is exactly a caller cancelled while its request
            # waited to be written: no command bytes reached the worker, the
            # abort-on-uncertain stop must not run, and the cancellation is
            # marked so a caller that already reserved native state can
            # release that reservation for a clean retry instead of the
            # uncertain handoff path. A post-write cancellation re-raises
            # untouched and keeps its uncertain outcome.
            raise PreWriteCancellation from None

    def _kill_owned(self) -> None:
        # Once the leader has been reaped its PID may be reused by an unrelated
        # process group. Never signal it through the retained numeric PID.
        if self.process is None or self.process.returncode is not None:
            return
        if sys.platform == "win32":
            self.process.kill()
        else:
            try:
                os.killpg(self.process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass

    @staticmethod
    def _owned_group_active(process: asyncio.subprocess.Process) -> bool:
        # The worker is started in its own POSIX session. A reaped leader
        # alone does not prove its stdout-owning descendants have exited.
        if sys.platform == "win32":
            return False
        try:
            os.killpg(process.pid, 0)
        except ProcessLookupError:
            return False
        except PermissionError:
            return True
        return True

    async def stop(self) -> None:
        """Serialize cleanup and retain ownership until the native worker is reaped.

        Failed or interrupted cleanup leaves the profile fenced for another stop
        attempt. Closed sessions never signal a stale, potentially reused PID.
        """
        self.failed = True
        self.late_awaits.clear()
        async with self.start_lock:
            async with self.stop_lock:
                if self.closed:
                    return
                await self._stop_owned()

    async def _stop_owned(self) -> None:
        """Bound one cleanup attempt without releasing a possibly live native owner."""
        process = self.process
        reaped = process is None or self._native_reaped
        try:
            if process is not None and not self._native_reaped:
                if process.returncode is None:
                    stdin = process.stdin
                    if stdin is None:
                        raise SessionError("SimpleX session is unavailable")
                    try:
                        async with asyncio.timeout(_STOP_TIMEOUT):
                            stdin.write(b'{"op":"close","id":"close"}\n')
                            await stdin.drain()
                            stdin.close()
                            await process.wait()
                    except (TimeoutError, BrokenPipeError, ConnectionResetError):
                        # Only an unreaped leader is safe to signal by its
                        # original process-group ID.
                        self._kill_owned()
                        await asyncio.wait_for(process.wait(), _DRAIN_TIMEOUT)
                if self.reader is not None:
                    try:
                        await asyncio.wait_for(
                            asyncio.shield(self.reader), _DRAIN_TIMEOUT
                        )
                    except TimeoutError:
                        self._kill_owned()
                        await asyncio.wait_for(self.reader, _DRAIN_TIMEOUT)
        finally:
            try:
                if process is not None and not self._native_reaped:
                    if process.returncode is None:
                        self._kill_owned()
                        await asyncio.wait_for(process.wait(), _DRAIN_TIMEOUT)
                    reaped = (
                        process.returncode is not None
                        and not self._owned_group_active(process)
                    )
                    self._native_reaped = reaped
            finally:
                if self.reader is not None and not self.reader.done():
                    self.reader.cancel()
                if (
                    self.ready is not None
                    and self.ready.done()
                    and not self.ready.cancelled()
                ):
                    self.ready.exception()
                if self.reader is not None:
                    await asyncio.gather(self.reader, return_exceptions=True)
                if reaped:
                    if self.lease is not None:
                        self.lease.close()
                        self.lease = None
                    self.closed = True
                elif process is not None and process.returncode is not None:
                    # Fencing releases this process's own pipe ends without
                    # touching the possibly live group; the subprocess
                    # transport is already reaped-safe because the leader's
                    # return code is set. Test doubles carry no transport.
                    transport = getattr(process, "_transport", None)
                    if transport is not None:
                        transport.close()
                    raise SessionError(
                        "SimpleX owned process group is still active; profile remains fenced"
                    )

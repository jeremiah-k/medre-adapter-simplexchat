"""Worker file-transfer operations against the pinned 7.1.3 wheel surface.

Acceptance reuses the SDK's own ``ReceiveFile`` command serialization
(``/freceive <id> approved_relays=on <destination>``); reading reuses the
SDK's ``chat_read_file`` helper when the completed file carries at-rest
crypto arguments and a plain disk read otherwise. Bytes never cross the RPC
line: reads spill to a caller-supplied path and report only the measured
size.
"""

from pathlib import Path

import pytest

pytestmark = [pytest.mark.simplexchat_sdk, pytest.mark.timeout(120)]


class FakeApi:
    def __init__(self, response=None, error=None):
        self.response = response
        self.error = error
        self.commands = []

    async def send_chat_cmd(self, command):
        self.commands.append(command)
        if self.error is not None:
            raise self.error
        return self.response


async def test_receive_file_uses_the_sdk_command_with_the_destination():
    from medre.adapters.simplexchat.worker import receive_file

    api = FakeApi(response={"type": "rcvFileAccepted"})
    result = await receive_file(api, file_id=5, destination="/state/rcv/9-5")
    assert result == {"outcome": "accepted"}
    (command,) = api.commands
    assert command.startswith("/freceive 5 approved_relays=on")
    assert command.endswith(" /state/rcv/9-5")


async def test_receive_file_reports_sender_cancellation_and_failure():
    from medre.adapters.simplexchat.worker import receive_file

    cancelled = await receive_file(
        FakeApi(response={"type": "rcvFileAcceptedSndCancelled"}),
        file_id=5,
        destination="/state/rcv/9-5",
    )
    assert cancelled == {"outcome": "cancelled"}
    rejected = await receive_file(
        FakeApi(response={"type": "chatCmdError"}),
        file_id=5,
        destination="/state/rcv/9-5",
    )
    assert rejected == {"outcome": "failed"}
    with pytest.raises(ValueError, match="native file identity"):
        await receive_file(FakeApi(), file_id="5", destination="/state/rcv/9-5")


async def test_read_file_reads_plain_files_to_the_spill_path(tmp_path: Path):
    from medre.adapters.simplexchat.worker import read_file

    source = tmp_path / "native.bin"
    source.write_bytes(b"plain-bytes")
    spill = tmp_path / "spill.bin"
    result = await read_file(
        FakeApi(),
        path=str(source),
        spill=str(spill),
        file_key=None,
        file_nonce=None,
        cap=1024,
    )
    assert result == {"outcome": "verified", "size": 11}
    assert spill.read_bytes() == b"plain-bytes"


async def test_read_file_reports_a_lost_spill_parent_as_failed(tmp_path: Path):
    """A spill write failure never passes for a missing source.

    The spill parent vanishing fails the write after the source read
    succeeded: ``failed`` keeps the owner's retry alive, while ``missing``
    would terminate the record permanently for a source that still exists.
    """
    from medre.adapters.simplexchat.worker import read_file

    source = tmp_path / "native.bin"
    source.write_bytes(b"plain-bytes")
    result = await read_file(
        FakeApi(),
        path=str(source),
        spill=str(tmp_path / "absent" / "spill.bin"),
        file_key=None,
        file_nonce=None,
        cap=1024,
    )
    assert result == {"outcome": "failed"}


async def test_read_file_caps_the_plain_read_one_byte_past_the_cap(tmp_path: Path):
    from medre.adapters.simplexchat.worker import read_file

    source = tmp_path / "native.bin"
    source.write_bytes(b"x" * 40)
    spill = tmp_path / "spill.bin"
    result = await read_file(
        FakeApi(),
        path=str(source),
        spill=str(spill),
        file_key=None,
        file_nonce=None,
        cap=8,
    )
    assert result == {"outcome": "verified", "size": 9}
    assert len(spill.read_bytes()) == 9


async def test_read_file_caps_decrypted_sources_at_the_spill(
    tmp_path: Path, monkeypatch
):
    import simplex_chat.core as sdk_core

    from medre.adapters.simplexchat.worker import read_file

    async def fake_read(path, args):
        return b"y" * 40

    monkeypatch.setattr(sdk_core, "chat_read_file", fake_read)
    at_rest = tmp_path / "native.bin"
    at_rest.write_bytes(b"encrypted-at-rest")
    spill = tmp_path / "spill.bin"
    result = await read_file(
        FakeApi(),
        path=str(at_rest),
        spill=str(spill),
        file_key="AQ==",
        file_nonce="Bg==",
        cap=8,
    )
    assert result == {"outcome": "verified", "size": 9}
    assert len(spill.read_bytes()) == 9


async def test_dispatch_forwards_the_cap_to_read_file(tmp_path: Path):
    """The worker dispatch passes the policy cap through to ``read_file``.

    ``read_file`` requires the keyword-only ``cap``; a dispatch that omits
    it fails every attachment read with ``TypeError`` before the source is
    ever touched, and ``NativeSession`` bypasses this call site.
    """
    from medre.adapters.simplexchat.worker import (
        NativeEvents,
        WorkerRuntime,
        run_command,
    )

    class Api:
        pass

    runtime = WorkerRuntime(queue=NativeEvents(1, ["group:1"]), settings={"user_id": 1})
    source = tmp_path / "src.bin"
    source.write_bytes(b"0123456789")
    spill = tmp_path / "spill.bin"
    result = await run_command(
        Api(),
        runtime,
        {"userId": 1},
        {
            "op": "read_file",
            "id": "0" * 32,
            "args": {"path": str(source), "spill": str(spill), "cap": 8},
        },
    )
    assert result == {"outcome": "verified", "size": 9}
    assert spill.read_bytes() == b"012345678"


async def test_read_file_rejects_an_invalid_cap(tmp_path: Path):
    from medre.adapters.simplexchat.worker import read_file

    with pytest.raises(ValueError, match="native file read cap"):
        await read_file(
            FakeApi(),
            path=str(tmp_path / "native.bin"),
            spill=str(tmp_path / "spill.bin"),
            file_key=None,
            file_nonce=None,
            cap=0,
        )
    with pytest.raises(ValueError, match="native file read cap"):
        await read_file(
            FakeApi(),
            path=str(tmp_path / "native.bin"),
            spill=str(tmp_path / "spill.bin"),
            file_key=None,
            file_nonce=None,
            cap="8",
        )


async def test_read_file_reports_gone_sources_as_missing(tmp_path: Path, monkeypatch):
    import simplex_chat.core as sdk_core

    from medre.adapters.simplexchat.worker import read_file

    async def fail_read(path, args):
        raise AssertionError("chat_read_file dispatched for a gone source")

    monkeypatch.setattr(sdk_core, "chat_read_file", fail_read)
    assert await read_file(
        FakeApi(),
        path="/state/rcv/9-5",
        spill=str(tmp_path / "spill.bin"),
        file_key="AQ==",
        file_nonce="Bg==",
        cap=1024,
    ) == {"outcome": "missing"}
    assert await read_file(
        FakeApi(),
        path=str(tmp_path / "gone.bin"),
        spill=str(tmp_path / "spill.bin"),
        file_key=None,
        file_nonce=None,
        cap=1024,
    ) == {"outcome": "missing"}


async def test_read_file_reports_an_unreadable_source_as_failed(
    tmp_path: Path, monkeypatch
):
    """An unreadable source fails instead of reporting a typed missing.

    A source that exists but cannot be read fails with EACCES, which is
    the owner's transient ``failed`` classification — only a read that
    proves the source absent reports the terminal ``missing`` verdict.
    The refusal is raised at the bounded read so the classification does
    not depend on filesystem privileges.
    """
    import medre.adapters.simplexchat.worker as worker_module
    from medre.adapters.simplexchat.worker import read_file

    # The classification is exercised through the bounded read directly:
    # a filesystem refusal is indistinguishable from the same failure
    # raised at the seam, and the monkeypatched read keeps the test
    # independent of runner privileges (CAP_DAC_OVERRIDE ignores chmod).
    def refused(*args, **kwargs):
        raise PermissionError(13, "Permission denied")

    monkeypatch.setattr(worker_module, "_read_capped", refused)
    result = await read_file(
        FakeApi(),
        path=str(tmp_path / "sealed" / "native.bin"),
        spill=str(tmp_path / "spill.bin"),
        file_key=None,
        file_nonce=None,
        cap=1024,
    )
    assert result == {"outcome": "failed"}


async def test_read_file_decrypts_at_rest_sources_through_the_sdk(
    tmp_path: Path, monkeypatch
):
    import simplex_chat.core as sdk_core

    from medre.adapters.simplexchat.worker import read_file

    calls = {}

    async def fake_read(path, args):
        calls["args"] = (path, args)
        return b"decrypted-bytes"

    monkeypatch.setattr(sdk_core, "chat_read_file", fake_read)
    at_rest = tmp_path / "native.bin"
    at_rest.write_bytes(b"encrypted-at-rest")
    spill = tmp_path / "spill.bin"
    result = await read_file(
        FakeApi(),
        path=str(at_rest),
        spill=str(spill),
        file_key="AQ==",
        file_nonce="Bg==",
        cap=1024,
    )
    assert result == {"outcome": "verified", "size": 15}
    assert calls["args"][1] == {"fileKey": "AQ==", "fileNonce": "Bg=="}
    assert spill.read_bytes() == b"decrypted-bytes"


async def test_read_file_bounds_the_encrypted_whole_decrypt_by_the_at_rest_size(
    tmp_path: Path, monkeypatch
):
    """A source whose plaintext must exceed the cap never decrypts.

    CryptoFile's at-rest size is the plaintext plus exactly its trailing
    16-byte auth tag, so a file larger than ``cap + 16`` proves the
    helper's whole-decrypt allocation would overshoot the cap before it
    starts. The read reports the derived plaintext size instead — the
    caller's existing oversize verdict consumes it — and the worker never
    holds the full plaintext a lying declared size advertised away. A
    source at the boundary still decrypts, bounded by the cap.
    """
    import simplex_chat.core as sdk_core

    from medre.adapters.simplexchat.worker import read_file

    calls = {}

    async def fake_read(path, args):
        calls["args"] = (path, args)
        return b"q" * 1024

    monkeypatch.setattr(sdk_core, "chat_read_file", fake_read)
    spill = tmp_path / "spill.bin"
    oversized = tmp_path / "oversized.bin"
    oversized.write_bytes(b"z" * (1024 + 17))  # plaintext 1025 > cap 1024
    result = await read_file(
        FakeApi(),
        path=str(oversized),
        spill=str(spill),
        file_key="AQ==",
        file_nonce="Bg==",
        cap=1024,
    )
    assert result == {"outcome": "verified", "size": 1025}
    assert "args" not in calls  # the helper never allocated
    assert not spill.exists()
    # At the exact boundary the plaintext is cap-sized: the decrypt runs.
    bounded = tmp_path / "bounded.bin"
    bounded.write_bytes(b"z" * (1024 + 16))
    result = await read_file(
        FakeApi(),
        path=str(bounded),
        spill=str(spill),
        file_key="AQ==",
        file_nonce="Bg==",
        cap=1024,
    )
    assert result == {"outcome": "verified", "size": 1024}
    assert calls["args"][1] == {"fileKey": "AQ==", "fileNonce": "Bg=="}
    assert spill.read_bytes() == b"q" * 1024

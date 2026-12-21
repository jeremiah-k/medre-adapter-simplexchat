"""The native file-transfer surface at the worker boundary.

The pinned 7.1.3 SDK delivers incoming files as ordinary ``newChatItems``
rows whose chat item carries a ``CIFile``; an accepted transfer later
completes through a standalone ``rcvFileComplete`` event carrying the
finished item. The worker's bounded event queue forwards both shapes so the
owner can decide acceptance and read completed bytes; malformed file rows
and sent-direction rows stay out.
"""

import pytest
from conftest import completed_file, file_complete_event, file_item, info, item

from medre.adapters.simplexchat.worker import NativeEvents


def event(number=1, user=1, **updates):
    return {
        "type": "newChatItems",
        "user": {"userId": user},
        "chatItems": [{"chatInfo": info(), "chatItem": item(number, **updates)}],
    }


def file_event(number=1, user=1, **file_updates):
    row = file_item(number, **file_updates)
    return {
        "type": "newChatItems",
        "user": {"userId": user},
        "chatItems": [{"chatInfo": info(), "chatItem": row}],
    }


def test_file_invitations_reach_the_owner_queue():
    buffer = NativeEvents(1, ["group:1"])
    assert buffer.feed(file_event(21))
    (record,) = buffer.take()
    assert record["chatItem"]["file"]["fileId"] == 7


def test_completed_file_rows_reach_the_owner_queue():
    buffer = NativeEvents(1, ["group:1"])
    assert buffer.feed(
        file_event(22, status="rcvComplete", source={"filePath": "/tmp/x"})
    )
    (record,) = buffer.take()
    assert record["chatItem"]["file"]["fileStatus"] == {"type": "rcvComplete"}


def test_rcv_file_complete_events_forward_the_finished_item():
    buffer = NativeEvents(1, ["group:1"])
    assert buffer.feed(file_complete_event(23, path="/tmp/x"))
    (record,) = buffer.take()
    assert record["chatItem"]["meta"]["itemId"] == 23
    assert record["chatItem"]["file"]["fileSource"]["filePath"] == "/tmp/x"


def test_sent_direction_and_malformed_file_rows_stay_out():
    buffer = NativeEvents(1, ["group:1"])
    sent = file_item(24)
    sent["content"] = {
        "type": "sndMsgContent",
        "msgContent": {"type": "file", "text": ""},
    }
    assert not buffer.feed(
        {
            "type": "newChatItems",
            "user": {"userId": 1},
            "chatItems": [{"chatInfo": info(), "chatItem": sent}],
        }
    )
    row = file_item(25)
    row["file"] = {"fileId": 3}
    assert not buffer.feed(
        {
            "type": "newChatItems",
            "user": {"userId": 1},
            "chatItems": [{"chatInfo": info(), "chatItem": row}],
        }
    )
    assert not buffer.take()


def test_mid_transfer_rows_wait_for_a_terminal_shape():
    buffer = NativeEvents(1, ["group:1"])
    assert buffer.feed(file_event(26, status="rcvTransfer"))
    (record,) = buffer.take()
    assert record["chatItem"]["file"]["fileStatus"] == {"type": "rcvTransfer"}


def test_file_rows_obey_the_user_and_channel_gates():
    buffer = NativeEvents(1, ["group:1"])
    assert not buffer.feed(file_event(27, user=2))
    assert not buffer.feed(file_complete_event(28, path="/tmp/x", user=2))
    assert not buffer.take()


def test_buffer_memory_bound_still_applies_to_file_rows():
    buffer = NativeEvents(1, ["group:1"])
    row = file_item(29)
    row["file"]["fileName"] = "x" * (1024 * 1024)
    with pytest.raises(RuntimeError, match="overflow"):
        buffer.feed(
            {
                "type": "newChatItems",
                "user": {"userId": 1},
                "chatItems": [{"chatInfo": info(), "chatItem": row}],
            }
        )

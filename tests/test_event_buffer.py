import pytest
from conftest import UPDATED_AT, deleted_item, edited_item, info, item

from medre.adapters.simplexchat.codec import SimplexChatCodec
from medre.adapters.simplexchat.worker import NativeEvents, chat_item_versions


def event(number=1, user=1, **updates):
    return {
        "type": "newChatItems",
        "user": {"userId": user},
        "chatItems": [{"chatInfo": info(), "chatItem": item(number, **updates)}],
    }


def updated_event(number=1, user=1, edited=True, **updates):
    row = edited_item(number, **updates)
    if not edited:
        del row["meta"]["updatedAt"]
        row["meta"]["itemEdited"] = False
    return {
        "type": "chatItemUpdated",
        "user": {"userId": user},
        "chatItem": {"chatInfo": info(), "chatItem": row},
    }


def deleted_event(number=1, user=1, by_user=False, hard_delete=False, **updates):
    # Real ChatItemDeletion payload: deletedChatItem is the pre-deletion
    # item; the marked-deleted post-state lives in toChatItem and is absent
    # for byUser=False hard-deletes.
    deletion = {"deletedChatItem": {"chatInfo": info(), "chatItem": item(number)}}
    if not hard_delete:
        deletion["toChatItem"] = {
            "chatInfo": info(),
            "chatItem": deleted_item(number, **updates),
        }
    return {
        "type": "chatItemsDeleted",
        "user": {"userId": user},
        "chatItemDeletions": [deletion],
        "byUser": by_user,
        "timed": False,
    }


def test_buffer_enforces_native_user_allowlist_and_received_text_only():
    buffer = NativeEvents(1, ["group:1"])
    assert not buffer.feed({"type": "chatItemsStatusesUpdated"})
    assert not buffer.feed(event(user=2))
    assert not buffer.feed(event(content={"type": "sndMsgContent"}))
    assert not buffer.feed(event(file={"fileId": 3}))
    assert not buffer.feed(
        event(content={"type": "rcvMsgContent", "msgContent": {"type": "image"}})
    )
    other = event()
    other["chatItems"][0]["chatInfo"]["groupInfo"]["groupId"] = 2
    assert not buffer.feed(other)
    assert buffer.feed(event())
    assert len(buffer.take()) == 1
    assert buffer.size == 0


def test_buffer_refuses_overflow_without_silently_discarding_items():
    buffer = NativeEvents(1, ["group:1"])
    for number in range(256):
        buffer.feed(event(number + 1))
    with pytest.raises(RuntimeError, match="overflow"):
        buffer.feed(event(257))
    ids = []
    for _ in range(8):
        rows = buffer.take()
        assert len(rows) == 32
        ids.extend(row["chatItem"]["meta"]["itemId"] for row in rows)
    assert ids == list(range(1, 257))
    assert not buffer.take()
    assert buffer.size == 0


def test_buffer_bounds_serialized_bytes_independently_of_item_count():
    buffer = NativeEvents(1, ["group:1"])
    with pytest.raises(RuntimeError, match="overflow"):
        buffer.feed(
            event(
                content={
                    "type": "rcvMsgContent",
                    "msgContent": {"type": "text", "text": "x" * (1024 * 1024)},
                }
            )
        )
    assert buffer.size == 0
    assert not buffer.records


def test_malformed_native_user_cannot_alias_an_allowed_user():
    with pytest.raises(ValueError, match="identity"):
        NativeEvents(1, ["group:1"]).feed(event(user=True))


def test_buffer_feeds_remote_edited_and_deleted_items():
    buffer = NativeEvents(1, ["group:1"])
    assert buffer.feed(updated_event(30))
    assert buffer.feed(deleted_event(31))
    rows = buffer.take()
    assert [row["chatItem"]["meta"]["itemId"] for row in rows] == [30, 31]
    assert rows[0]["chatItem"]["content"]["type"] == "rcvMsgContent"
    assert rows[0]["chatItem"]["meta"]["itemEdited"] is True
    assert rows[1]["chatItem"]["meta"]["itemDeleted"] == {
        "type": "deleted",
        "deletedTs": UPDATED_AT,
    }


def test_buffer_skips_local_deletions_and_unedited_updates():
    buffer = NativeEvents(1, ["group:1"])
    assert not buffer.feed(deleted_event(by_user=True))
    assert not buffer.feed(updated_event(edited=False))
    assert not buffer.feed({"type": "chatItemsDeleted", "user": {"userId": 1}})


def test_buffer_excludes_moderation_rewritten_post_states():
    # Full-delete moderation rewrites the post-state content to rcvModerated
    # (the pinned SDK's updateGroupChatItemModerated) and marks it moderated.
    # The same event shape also carries moderation-at-arrival rows, so
    # moderated post-states stay out of live deletion ingress entirely;
    # moderation deletions of previously admitted items recover through
    # restart history instead, where the admission ledger proves prior
    # visibility. Plain remote deletions keep flowing.
    buffer = NativeEvents(1, ["group:1"])
    assert not buffer.feed(
        deleted_event(31, deleted_type="moderated", content={"type": "rcvModerated"})
    )
    assert buffer.size == 0
    assert not buffer.take()
    assert buffer.feed(deleted_event(32))
    (row,) = buffer.take()
    assert row["chatItem"]["meta"]["itemDeleted"]["type"] == "deleted"


def test_buffer_drops_hard_deletes_that_leave_no_post_state():
    # byUser=False hard-deletes (full-delete contacts) remove the row
    # entirely: without a toChatItem there is no marked item left to decode,
    # so the entry is dropped deliberately rather than misread as a mutation.
    buffer = NativeEvents(1, ["group:1"])
    assert not buffer.feed(deleted_event(31, hard_delete=True))
    assert buffer.size == 0
    assert not buffer.take()


def test_buffer_filters_mutation_rows_like_created_rows():
    buffer = NativeEvents(1, ["group:1"])
    assert not buffer.feed(updated_event(user=2))
    assert not buffer.feed(deleted_event(user=2))
    assert not buffer.feed(updated_event(file={"fileId": 3}))
    assert not buffer.feed(updated_event(content={"type": "sndMsgContent"}))
    assert not buffer.feed(
        deleted_event(content={"type": "sndDeleted", "deleteMode": "internal"})
    )
    other = updated_event()
    other["chatItem"]["chatInfo"]["groupInfo"]["groupId"] = 2
    assert not buffer.feed(other)
    other = deleted_event()
    other["chatItemDeletions"][0]["toChatItem"]["chatInfo"]["groupInfo"]["groupId"] = 2
    assert not buffer.feed(other)


def test_buffer_bounds_mutation_rows_under_the_shared_budget():
    buffer = NativeEvents(1, ["group:1"])
    for number in range(256):
        assert buffer.feed(updated_event(number + 1))
    with pytest.raises(RuntimeError, match="overflow"):
        buffer.feed(updated_event(257))
    rows = []
    for _ in range(8):
        rows.extend(buffer.take())
    assert [row["chatItem"]["meta"]["itemId"] for row in rows] == list(range(1, 257))
    assert buffer.size == 0


def test_remote_deletion_payload_flows_from_worker_feed_to_canonical_decode(config):
    buffer = NativeEvents(1, ["group:1"])
    assert buffer.feed(deleted_event(31))
    (row,) = buffer.take()
    event = SimplexChatCodec(config, "profile").decode(row["chatInfo"], row["chatItem"])
    assert event.event_kind == "message.deleted"
    assert event.payload == {}
    assert event.relations[0].relation_type == "delete"
    assert (
        event.relations[0].target_native_ref.native_message_id
        == "profile:user:1:group:1:item:31"
    )
    assert row["chatItem"]["meta"]["itemDeleted"]["type"] == "deleted"


def test_moderation_at_creation_stays_outside_the_canonical_stream():
    # The pinned SDK delivers moderation-at-creation as a newChatItems row
    # with rcvModerated content and an itemDeleted {moderated} marker, and
    # marks an arriving message moderated without full delete in the same
    # turn (Subscriber.hs applyModeration creates the row, marks it, and
    # emits chatItemsDeleted byUser=False whose post-state row is
    # indistinguishable from a moderation of a long-standing item). The
    # canonical exclusion is transport-enforced twice: the feed forwards
    # received newChatItems rows only with rcvMsgContent, and moderated
    # post-states stay out of the deletion path by their marker.
    buffer = NativeEvents(1, ["group:1"])
    moderated_creation = event(content={"type": "rcvModerated"})
    moderated_creation["chatItems"][0]["chatItem"]["meta"]["itemDeleted"] = {
        "type": "moderated"
    }
    assert not buffer.feed(moderated_creation)
    assert not buffer.feed(deleted_event(31, deleted_type="moderated"))
    assert buffer.size == 0
    assert not buffer.take()


async def test_item_versions_lookup_verifies_identity():
    class FakeApi:
        def __init__(self, response=None, fail=False):
            self.response, self.fail = response, fail
            self.commands = []

        async def send_chat_cmd(self, command):
            self.commands.append(command)
            if self.fail:
                raise RuntimeError("native command failed")
            return self.response

    baseline = object()

    def item_info(user=1, chat=1, item_id=20, versions=baseline):
        return {
            "type": "chatItemInfo",
            "user": {"userId": user},
            "chatItem": {
                "chatInfo": {"type": "group", "groupInfo": {"groupId": chat}},
                "chatItem": {
                    "meta": {"itemId": item_id},
                    "content": {"type": "rcvMsgContent"},
                },
            },
            "chatItemInfo": {
                "itemVersions": (
                    [{"chatItemVersionId": 3}, {"chatItemVersionId": 9}]
                    if versions is baseline
                    else versions
                )
            },
        }

    api = FakeApi(item_info())
    verified = await chat_item_versions(
        api, user_id=1, chat_type="group", chat_id=1, item_id=20
    )
    # The verified reply carries exactly the newest row, never the list,
    # plus the item's own CIFile (absent on this file-less row).
    assert verified == {
        "outcome": "verified",
        "version": {"chatItemVersionId": 9},
        "file": None,
    }
    assert api.commands == ["/_get item info #1 20"]
    # A failed read and every identity or shape mismatch stay unverified.
    unverified = [
        FakeApi(item_info(user=2)),
        FakeApi(item_info(chat=2)),
        FakeApi(item_info(item_id=21)),
        FakeApi({"type": "chatCmdError"}),
        FakeApi(item_info(versions=[])),
        FakeApi(item_info(versions=None)),
        FakeApi(fail=True),
    ]
    for broken in unverified:
        assert await chat_item_versions(
            broken, user_id=1, chat_type="group", chat_id=1, item_id=20
        ) == {"outcome": "unverified"}
    # A verified exact item that is deleted or moderated with no version
    # rows left is terminally superseded, never retryable.
    deleted = item_info(versions=[])
    deleted["chatItem"]["chatItem"]["meta"]["itemDeleted"] = {"type": "deleted"}
    moderated = item_info(versions=[])
    moderated["chatItem"]["chatItem"]["meta"]["itemDeleted"] = {"type": "moderated"}
    assert await chat_item_versions(
        FakeApi(deleted), user_id=1, chat_type="group", chat_id=1, item_id=20
    ) == {"outcome": "absent"}
    assert await chat_item_versions(
        FakeApi(moderated), user_id=1, chat_type="group", chat_id=1, item_id=20
    ) == {"outcome": "absent"}
    # A malformed ``itemVersions`` field stays unverified even on a
    # deleted or moderated row: only a valid empty list is authoritative
    # absence, and the pinned contract serializes the field as a list for
    # every verified item (the native client synthesizes one row when the
    # store holds none).
    omitted = item_info()
    del omitted["chatItemInfo"]["itemVersions"]
    omitted["chatItem"]["chatItem"]["meta"]["itemDeleted"] = {"type": "deleted"}
    rewritten = item_info(versions={})
    rewritten["chatItem"]["chatItem"]["meta"]["itemDeleted"] = {"type": "moderated"}
    for broken in (FakeApi(omitted), FakeApi(rewritten)):
        assert await chat_item_versions(
            broken, user_id=1, chat_type="group", chat_id=1, item_id=20
        ) == {"outcome": "unverified"}
    direct = FakeApi(item_info(chat=4))
    direct.response["chatItem"]["chatInfo"] = {
        "type": "direct",
        "contact": {"contactId": 4},
    }
    assert await chat_item_versions(
        direct, user_id=1, chat_type="direct", chat_id=4, item_id=20
    ) == {
        "outcome": "verified",
        "version": {"chatItemVersionId": 9},
        "file": None,
    }
    assert direct.commands == ["/_get item info @4 20"]
    boolean_item = item_info(item_id=True)
    assert await chat_item_versions(
        FakeApi(boolean_item), user_id=1, chat_type="group", chat_id=1, item_id=1
    ) == {"outcome": "unverified"}

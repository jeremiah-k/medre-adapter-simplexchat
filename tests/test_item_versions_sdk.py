"""Store-error contracts for the typed native reads at the 7.1.3 pin.

The store's absence verdict rides ``ChatAPIError.store_error_type``; the
typed item-version lookup maps ``chatItemNotFound`` to the terminal
``absent`` outcome while every other failure stays ``unverified`` and
retryable, and the typed history page read maps the same verdict on a
``before`` anchor to an outcome that carries the newest page. The verified
item-version reply carries exactly the newest version row: the adapter
resolves only the max-id row, so the full list never crosses the wire.
"""

import pytest

pytestmark = [pytest.mark.simplexchat_sdk, pytest.mark.timeout(120)]


class FakeApi:
    def __init__(self, error=None, fail=False, response=None):
        self.error, self.fail, self.response = error, fail, response

    async def send_chat_cmd(self, command):
        if self.fail:
            raise RuntimeError("native command failed")
        if self.error is not None:
            raise self.error
        return self.response


async def test_store_absence_is_typed_and_other_failures_stay_unverified():
    from simplex_chat.core import ChatAPIError

    from medre.adapters.simplexchat.worker import chat_item_versions

    # The authoritative absence verdict is terminal, never retryable.
    missing = FakeApi(
        error=ChatAPIError(
            "missing",
            {"type": "storeError", "storeError": {"type": "chatItemNotFound"}},
        )
    )
    assert await chat_item_versions(
        missing, user_id=1, chat_type="group", chat_id=1, item_id=20
    ) == {"outcome": "absent"}
    # A store error for any other reason, a generic failed read, and a
    # malformed response all stay unverified so the caller keeps retrying.
    unverified = [
        FakeApi(
            error=ChatAPIError(
                "other",
                {"type": "storeError", "storeError": {"type": "duplicateName"}},
            )
        ),
        FakeApi(error=ChatAPIError("private error")),
        FakeApi(fail=True),
        FakeApi(response={"type": "chatCmdError"}),
    ]
    for broken in unverified:
        assert await chat_item_versions(
            broken, user_id=1, chat_type="group", chat_id=1, item_id=20
        ) == {"outcome": "unverified"}


def item_info(versions):
    return {
        "type": "chatItemInfo",
        "user": {"userId": 1},
        "chatItem": {
            "chatInfo": {"type": "group", "groupInfo": {"groupId": 1}},
            "chatItem": {
                "meta": {"itemId": 20},
                "content": {"type": "rcvMsgContent"},
            },
        },
        "chatItemInfo": {"itemVersions": versions},
    }


async def test_reply_carries_exactly_the_newest_version():
    from medre.adapters.simplexchat.worker import chat_item_versions

    newest = {"chatItemVersionId": 45, "msgContent": {"type": "text", "text": "new"}}
    older = {"chatItemVersionId": 41, "msgContent": {"type": "text", "text": "old"}}
    oldest = {"chatItemVersionId": 12, "msgContent": {"type": "text", "text": "old"}}
    # Native rows arrive unsorted; the newest wins in every arrangement.
    arrangements = [
        [oldest, newest, older],
        [newest, older, oldest],
        [older, oldest, newest],
    ]
    for rows in arrangements:
        assert await chat_item_versions(
            FakeApi(response=item_info(rows)),
            user_id=1,
            chat_type="group",
            chat_id=1,
            item_id=20,
        ) == {"outcome": "verified", "version": newest, "file": None}


async def test_rows_without_usable_version_ids_stay_unverified():
    from medre.adapters.simplexchat.worker import chat_item_versions

    newest = {"chatItemVersionId": 45, "msgContent": {"type": "text", "text": "new"}}
    broken_lists = [
        [{"chatItemVersionId": "45"}, newest],
        [{"chatItemVersionId": 0}, newest],
        [{"chatItemVersionId": 2**63}, newest],
        [{"chatItemVersionId": True}, newest],
        ["not-a-row", newest],
    ]
    for rows in broken_lists:
        assert await chat_item_versions(
            FakeApi(response=item_info(rows)),
            user_id=1,
            chat_type="group",
            chat_id=1,
            item_id=20,
        ) == {"outcome": "unverified"}


async def test_a_long_version_history_serializes_only_the_newest_row():
    from medre.adapters.simplexchat.worker import chat_item_versions

    rows = [
        {"chatItemVersionId": n, "msgContent": {"type": "text", "text": "v"}}
        for n in range(1, 5001)
    ]
    newest = {"chatItemVersionId": 9001, "msgContent": {"type": "text", "text": "new"}}
    rows.append(newest)
    assert await chat_item_versions(
        FakeApi(response=item_info(rows)),
        user_id=1,
        chat_type="group",
        chat_id=1,
        item_id=20,
    ) == {"outcome": "verified", "version": newest, "file": None}


class AnchorApi:
    """A store whose `before` anchor row no longer exists."""

    def __init__(self, error):
        self.error, self.commands = error, []

    async def send_chat_cmd(self, command):
        self.commands.append(command)
        raise self.error

    async def api_get_chat(self, chat_type, chat_id, count):
        self.commands.append((chat_type, chat_id, count))
        return {
            "chatInfo": {"type": "group", "groupInfo": {"groupId": 1}},
            "chatItems": [],
        }


async def test_history_anchor_absence_is_typed_and_carries_the_newest_page():
    from simplex_chat.core import ChatAPIError

    from medre.adapters.simplexchat.worker import chat_history_page

    anchor = AnchorApi(
        ChatAPIError(
            "missing",
            {"type": "storeError", "storeError": {"type": "chatItemNotFound"}},
        )
    )
    assert await chat_history_page(
        anchor, chat_type="group", chat_id=1, before=20, count=64
    ) == {
        "anchor": "missing",
        "chatInfo": {"type": "group", "groupInfo": {"groupId": 1}},
        "chatItems": [],
    }
    assert anchor.commands[0] == "/_get chat #1 before=20 count=64"
    assert anchor.commands[1] == ("group", 1, 64)

    # Every other read failure stays an error the session reports, and
    # the newest page is never read on its behalf.
    class BrokenAnchorApi:
        async def send_chat_cmd(self, command):
            raise ChatAPIError(
                "other",
                {"type": "storeError", "storeError": {"type": "duplicateName"}},
            )

        async def api_get_chat(self, chat_type, chat_id, count):
            raise AssertionError("the newest page must not be read")

    with pytest.raises(ChatAPIError):
        await chat_history_page(
            BrokenAnchorApi(), chat_type="group", chat_id=1, before=20, count=64
        )

    # A malformed page response stays an error.
    class MalformedPageApi:
        async def send_chat_cmd(self, command):
            return {"type": "chatCmdError"}

        async def api_get_chat(self, chat_type, chat_id, count):
            raise AssertionError("the newest page must not be read")

    with pytest.raises(RuntimeError, match="history response"):
        await chat_history_page(
            MalformedPageApi(), chat_type="group", chat_id=1, before=20, count=64
        )

    # The no-anchor read serves the newest page without a store command.
    class NewestPageApi:
        def __init__(self):
            self.reads = []

        async def send_chat_cmd(self, command):
            raise AssertionError("a page without an anchor needs no store command")

        async def api_get_chat(self, chat_type, chat_id, count):
            self.reads.append((chat_type, chat_id, count))
            return {
                "chatInfo": {"type": "direct", "contact": {"contactId": 2}},
                "chatItems": [{"meta": {"itemId": 1}}],
            }

    newest = NewestPageApi()
    assert await chat_history_page(
        newest, chat_type="direct", chat_id=2, before=None, count=64
    ) == {
        "chatInfo": {"type": "direct", "contact": {"contactId": 2}},
        "chatItems": [{"meta": {"itemId": 1}}],
    }
    assert newest.reads == [("direct", 2, 64)]

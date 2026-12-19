"""Store-error contracts for the typed item-version lookup at the 7.1.3 pin.

The store's absence verdict rides ``ChatAPIError.store_error_type``; the
worker maps ``chatItemNotFound`` to the terminal ``absent`` outcome while
every other failure stays ``unverified`` and retryable. The verified reply
carries exactly the newest version row: the adapter resolves only the
max-id row, so the full list never crosses the wire.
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
        ) == {"outcome": "verified", "version": newest}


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
    ) == {"outcome": "verified", "version": newest}

"""Store-error contracts for the typed item-version lookup at the 7.1.3 pin.

The store's absence verdict rides ``ChatAPIError.store_error_type``; the
worker maps ``chatItemNotFound`` to the terminal ``absent`` outcome while
every other failure stays ``unverified`` and retryable.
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

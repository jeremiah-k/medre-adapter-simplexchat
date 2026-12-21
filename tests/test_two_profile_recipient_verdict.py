"""Offline refusals for two-profile recipient records, not observation authenticity."""

from __future__ import annotations

import importlib.util
import json
from pathlib import Path

import pytest

PATH = Path(__file__).resolve().parents[1] / "scripts/qualify_two_profile_recipient.py"
spec = importlib.util.spec_from_file_location("simplex_two_profile_gate", PATH)
assert spec is not None and spec.loader is not None
gate = importlib.util.module_from_spec(spec)
spec.loader.exec_module(gate)

CORE = "b" * 40
PROVIDER = "a" * 40
HARNESS = "c" * 40
DIGEST_A = "1" * 64
DIGEST_B = "2" * 64
DIGEST_C = "3" * 64
DIGEST_D = "4" * 64
DIGEST_E = "5" * 64
DIGEST_F = "6" * 64
FILE_BUDGET = 1024 * 1024
FILE_SIZE = 64 * 1024
OVERSIZE_SIZE = FILE_BUDGET + 128 * 1024


def observation(**updates):
    base = {
        "channel": "group:6",
        "item_id": 21,
        "text_sha256": DIGEST_A,
        "sender_member_sha256": DIGEST_B,
        "quoted_item_id": None,
        "quoted_text_sha256": None,
        "observed_ns": 1300,
    }
    base.update(updates)
    return base


def ledger(**updates):
    base = {
        "event_id": "event-p",
        "outbox_id": "outbox-p",
        "attempt_number": 1,
        "channel": "group:5",
        "native_ref": "lease:user:1:group:5:item:41",
        "native_item_id": 41,
        "accepted": True,
    }
    base.update(updates)
    return base


def qualified_record():
    record = gate.template()
    record.update(
        core_commit=CORE,
        provider_commit=PROVIDER,
        adapter_id="qualifytwo",
        sender_profile_tag="sender-tag",
        recipient_profile_tag="recipient-tag",
        target_channel="group:5",
        recipient_target_channel="group:6",
        sibling_channels=["group:7"],
        recipient_sibling_channels=["group:8"],
        roster_member_sha256s={
            "group:6": [DIGEST_B, DIGEST_C],
            "group:8": [DIGEST_B, DIGEST_C],
        },
        servers_local_only=True,
        provider_src_matches_pin=True,
        harness_commit=HARNESS,
    )
    record["sender_worker"] = {
        "pid": 100,
        "ready_ns": 1100,
        "exited_ns": 1600,
        "exit_signal": "SIGKILL",
        "redrive_pid": 200,
        "redrive_ready_ns": 1800,
        "redrive_started_ns": 1750,
        "stopped_ns": 3000,
    }
    record["recipient_worker"] = {"pid": 300, "ready_ns": 1050, "stopped_ns": 2300}
    record["file_worker"] = {"pid": 400, "ready_ns": 2450, "stopped_ns": 2900}
    cases = record["cases"]
    cases["group_send_observed"] = {
        "passed": True,
        "sent_text_sha256": DIGEST_A,
        "send_ns": 1200,
        "ledger": ledger(),
        "expected_attempt": {
            "event_id": "event-p",
            "outbox_id": "outbox-p",
            "attempt_number": 1,
        },
        "observations": [observation()],
        "sibling_observations": [],
    }
    cases["native_quote_target"] = {
        "passed": True,
        "sent_text_sha256": DIGEST_D,
        "send_ns": 1400,
        "ledger": ledger(
            event_id="event-r",
            outbox_id="outbox-r",
            native_ref="lease:user:1:group:5:item:43",
            native_item_id=43,
        ),
        "expected_attempt": {
            "event_id": "event-r",
            "outbox_id": "outbox-r",
            "attempt_number": 1,
        },
        "observations": [
            observation(
                item_id=44,
                text_sha256=DIGEST_D,
                quoted_item_id=21,
                quoted_text_sha256=DIGEST_A,
                observed_ns=1500,
            )
        ],
        "sibling_observations": [],
        "parent_item_id": 21,
        "parent_text_sha256": DIGEST_A,
    }
    cases["restart_continuation"] = {
        "passed": True,
        "redrive_ns": 1900,
        "kill_ns": 1550,
        "reused_native_ref": "lease:user:1:group:5:item:43",
        "ledger": ledger(
            event_id="event-r",
            outbox_id="outbox-r",
            native_ref="lease:user:1:group:5:item:43",
            native_item_id=43,
        ),
        "reply_text_sha256": DIGEST_D,
        "reply_observations_total": 1,
        "reply_retained_after_redrive": True,
        "new_sends": 0,
    }
    cases["transient_worker_admission"] = {
        "passed": True,
        "sent_text_sha256": DIGEST_C,
        "recipient_send_ns": 1700,
        "journal_entry": {
            "event_id": "event-t",
            "text_sha256": DIGEST_C,
            "provenance": "recovered",
            "channel": "group:5",
            "event_kind": "message.created",
            "admitted_ns": 1850,
        },
    }
    cases["file_transfer"] = {
        "passed": True,
        "send_ns": 2500,
        "sent_file_sha256": DIGEST_E,
        "sent_file_size": FILE_SIZE,
        "ledger": ledger(
            event_id="event-f",
            outbox_id="outbox-f",
            native_ref="lease:user:1:group:5:item:45",
            native_item_id=45,
        ),
        "expected_attempt": {
            "event_id": "event-f",
            "outbox_id": "outbox-f",
            "attempt_number": 1,
        },
        "received_file_protocol": "xftp",
        "received_entry": {
            "event_id": "event-rf",
            "event_kind": "message.file",
            "channel": "group:6",
            "provenance": "live",
            "file_sha256": DIGEST_E,
            "size_bytes": FILE_SIZE,
            "admitted_ns": 2600,
        },
        "oversize_send_ns": 2700,
        "oversize_sent_file_sha256": DIGEST_F,
        "oversize_sent_file_size": OVERSIZE_SIZE,
        "oversize_ledger": ledger(
            event_id="event-o",
            outbox_id="outbox-o",
            native_ref="lease:user:1:group:5:item:46",
            native_item_id=46,
        ),
        "oversize_expected_attempt": {
            "event_id": "event-o",
            "outbox_id": "outbox-o",
            "attempt_number": 1,
        },
        "oversize_refusal": {
            "event_id": "event-ro",
            "event_kind": "message.file",
            "channel": "group:6",
            "provenance": "live",
            "declared_size": OVERSIZE_SIZE,
            "unavailable_reason": "oversized",
            "admitted_ns": 2800,
        },
        "max_recipient_attachment_bytes": FILE_BUDGET,
    }
    return record


def validate(record):
    return gate.evaluate(
        record, expected_core_commit=CORE, expected_provider_commit=PROVIDER
    )


def test_template_is_deliberately_unqualified():
    assert validate(gate.template())


def test_structurally_complete_record_is_accepted():
    assert validate(qualified_record()) == ()


def test_stale_revisions_are_refused():
    for field, value in (
        ("core_commit", "d" * 40),
        ("provider_commit", "d" * 40),
        ("sdk_version", "not-the-pinned-version"),
        ("provider_src_matches_pin", False),
    ):
        record = qualified_record()
        record[field] = value
        assert validate(record), field
    record = qualified_record()
    record["harness_commit"] = "deadbeef"
    assert validate(record)


def test_identical_profile_tags_are_not_independent():
    record = qualified_record()
    record["recipient_profile_tag"] = record["sender_profile_tag"]
    assert validate(record)


def test_link_like_profile_tags_are_refused():
    record = qualified_record()
    record["sender_profile_tag"] = "sender@smp://host"
    assert validate(record)


def test_unknown_top_level_fields_are_refused():
    record = qualified_record()
    record["unexpected"] = "do-not-echo"
    assert validate(record)


def test_local_server_restriction_is_required():
    record = qualified_record()
    record["servers_local_only"] = False
    assert validate(record)


def test_recipient_lifecycle_must_cover_the_campaign():
    record = qualified_record()
    record["recipient_worker"]["stopped_ns"] = 1150
    reasons = validate(record)
    assert any("after the recipient observer stopped" in reason for reason in reasons)
    record = qualified_record()
    record["recipient_worker"]["ready_ns"] = 1900
    assert any("was ready" in reason for reason in validate(record))


@pytest.mark.parametrize(
    "updates",
    [
        {"accepted": False},
        {"channel": "group:7"},
        {"native_ref": "lease:user:1:group:5:item:99"},
        {"native_item_id": 0},
        {"event_id": ""},
        {"attempt_number": 0},
    ],
)
def test_ledger_disagreement_is_refused(updates):
    record = qualified_record()
    record["cases"]["group_send_observed"]["ledger"] = ledger(**updates)
    assert validate(record)


def test_observed_plaintext_must_match_the_send():
    record = qualified_record()
    record["cases"]["group_send_observed"]["observations"][0]["text_sha256"] = DIGEST_D
    assert any("plaintext differs" in reason for reason in validate(record))


def test_observation_on_a_different_channel_is_refused():
    record = qualified_record()
    record["cases"]["group_send_observed"]["observations"][0]["channel"] = "group:8"
    reasons = validate(record)
    assert any("not on the target channel" in reason for reason in reasons)


def test_sibling_delivery_is_a_refusal():
    record = qualified_record()
    record["cases"]["group_send_observed"]["sibling_observations"] = [observation()]
    assert any("sibling destination received" in reason for reason in validate(record))


def test_duplicate_observation_of_one_native_item_is_refused():
    record = qualified_record()
    record["cases"]["native_quote_target"]["observations"][0]["item_id"] = 21
    record["cases"]["native_quote_target"]["observations"][0]["text_sha256"] = DIGEST_D
    assert any("duplicate observation" in reason for reason in validate(record))


def test_unknown_peer_observation_is_refused():
    record = qualified_record()
    record["cases"]["group_send_observed"]["observations"][0][
        "sender_member_sha256"
    ] = ("f" * 64)
    assert any("outside the recipient roster" in reason for reason in validate(record))


def test_multiple_observations_are_refused():
    record = qualified_record()
    record["cases"]["group_send_observed"]["observations"].append(
        observation(item_id=22)
    )
    assert any("exactly one" in reason for reason in validate(record))


@pytest.mark.parametrize(
    "updates",
    [
        {"quoted_item_id": None, "quoted_text_sha256": None},
        {"quoted_item_id": 99, "quoted_text_sha256": DIGEST_A},
        {"quoted_item_id": 21, "quoted_text_sha256": DIGEST_B},
        {"quoted_item_id": 21},
    ],
)
def test_wrong_or_missing_quote_targets_are_refused(updates):
    record = qualified_record()
    record["cases"]["native_quote_target"]["observations"][0] = observation(
        item_id=44, text_sha256=DIGEST_D, **updates
    )
    reasons = validate(record)
    assert any("quote" in reason for reason in reasons)


def test_quote_target_not_bound_to_the_observed_parent_is_refused():
    record = qualified_record()
    record["cases"]["native_quote_target"]["parent_item_id"] = 30
    assert any("declared parent differs" in reason for reason in validate(record))


def test_restart_without_a_fresh_worker_is_refused():
    record = qualified_record()
    record["sender_worker"]["redrive_pid"] = record["sender_worker"]["pid"]
    assert any("fresh worker" in reason for reason in validate(record))


def test_restart_resubmission_is_refused():
    record = qualified_record()
    record["cases"]["restart_continuation"]["new_sends"] = 1
    assert any("must not submit new sends" in reason for reason in validate(record))


def test_restart_with_a_duplicated_reply_copy_is_refused():
    record = qualified_record()
    record["cases"]["restart_continuation"]["reply_observations_total"] = 2
    assert any("exactly one reply copy" in reason for reason in validate(record))


def test_restart_with_an_unreused_reference_is_refused():
    record = qualified_record()
    record["cases"]["restart_continuation"]["reused_native_ref"] = "lease:x:item:1"
    assert any("was not reused" in reason for reason in validate(record))


def test_restart_before_the_injected_failure_is_refused():
    record = qualified_record()
    record["cases"]["restart_continuation"]["redrive_ns"] = 1500
    assert any("follow the worker exit" in reason for reason in validate(record))


def test_transient_send_outside_the_worker_failure_window_is_refused():
    record = qualified_record()
    record["cases"]["transient_worker_admission"]["recipient_send_ns"] = 1200
    assert any(
        "while the sender worker is down" in reason for reason in validate(record)
    )


def test_missing_transient_admission_is_refused():
    record = qualified_record()
    record["cases"]["transient_worker_admission"]["journal_entry"] = None
    assert any("durable admission" in reason for reason in validate(record))


@pytest.mark.parametrize(
    "updates",
    [
        {"text_sha256": DIGEST_D},
        {"provenance": "history"},
        {"channel": "group:8"},
        {"channel": "group:6"},
        {"event_kind": "message.edited"},
        {"provenance": []},
        {"admitted_ns": 1720},
        {"event_id": ""},
        {"admitted_ns": None},
    ],
)
def test_contradictory_admission_journal_entries_are_refused(updates):
    record = qualified_record()
    entry = dict(record["cases"]["transient_worker_admission"]["journal_entry"])
    entry.update(updates)
    record["cases"]["transient_worker_admission"]["journal_entry"] = entry
    assert validate(record)


def test_each_case_is_mandatory():
    for name in gate.CASES:
        record = qualified_record()
        record["cases"][name]["passed"] = False
        assert validate(record), name


def test_cli_validation_refuses_incomplete_records(tmp_path, capsys):
    path = tmp_path / "record.json"
    path.write_text(json.dumps(gate.template()))
    assert (
        gate.main(
            [
                "--validate",
                str(path),
                "--core-commit",
                CORE,
                "--provider-commit",
                PROVIDER,
            ]
        )
        == 1
    )
    assert "Unqualified" in capsys.readouterr().err


def test_cli_validation_requires_explicit_target_revisions(tmp_path):
    path = tmp_path / "record.json"
    path.write_text("{}")
    with pytest.raises(SystemExit) as exc:
        gate.main(["--validate", str(path)])
    assert exc.value.code == 2


def test_cli_duplicate_fields_refuse_without_echoing_record(tmp_path, capsys):
    path = tmp_path / "duplicate.json"
    path.write_text('{"format":"private-marker","format":"contradictory"}')
    assert (
        gate.main(
            [
                "--validate",
                str(path),
                "--core-commit",
                CORE,
                "--provider-commit",
                PROVIDER,
            ]
        )
        == 2
    )
    assert "private-marker" not in capsys.readouterr().err


@pytest.mark.parametrize("mode", ["--template", "--check-sdk"])
def test_campaign_setup_refuses_wrong_installed_sdk(mode, monkeypatch, capsys):
    monkeypatch.setattr(gate.importlib.metadata, "version", lambda _: "stale")
    assert gate.main([mode]) == 1
    output = capsys.readouterr()
    assert not output.out
    assert "does not match" in output.err


@pytest.mark.parametrize("mode", ["--template", "--check-sdk"])
def test_campaign_setup_refuses_missing_sdk(mode, monkeypatch, capsys):
    def missing(name):
        raise gate.importlib.metadata.PackageNotFoundError(name)

    monkeypatch.setattr(gate.importlib.metadata, "version", missing)
    assert gate.main([mode]) == 1
    assert not capsys.readouterr().out


def test_installed_sdk_check_accepts_exact_pin(monkeypatch, capsys):
    monkeypatch.setattr(
        gate.importlib.metadata, "version", lambda _: gate._pinned_sdk()
    )
    assert gate.main(["--check-sdk"]) == 0
    assert gate._pinned_sdk() in capsys.readouterr().out


@pytest.mark.parametrize("case", gate.CASES)
def test_case_cannot_be_null(case):
    record = qualified_record()
    record["cases"][case] = None
    assert any("evidence objects" in reason for reason in validate(record))


@pytest.mark.parametrize(
    "target,siblings",
    [
        ("target_channel", "sibling_channels"),
        ("recipient_target_channel", "recipient_sibling_channels"),
    ],
)
def test_target_must_not_be_its_own_sibling(target, siblings):
    record = qualified_record()
    record[siblings] = [record[target]]
    assert any("must not include" in reason for reason in validate(record))


def test_missing_target_roster_is_refused():
    record = qualified_record()
    del record["roster_member_sha256s"]["group:6"]
    assert validate(record)


def test_roster_wrong_shape_is_refusal_not_traceback():
    record = qualified_record()
    record["roster_member_sha256s"] = [DIGEST_B]
    assert any("roster" in reason.lower() for reason in validate(record))


def test_duplicate_roster_members_are_not_independent():
    record = qualified_record()
    record["roster_member_sha256s"]["group:6"] = [DIGEST_B, DIGEST_B]
    assert validate(record)


def test_quote_declared_and_observed_parent_must_agree():
    record = qualified_record()
    quote = record["cases"]["native_quote_target"]
    quote["parent_item_id"] = 30
    quote["observations"][0]["quoted_item_id"] = 30
    assert any("declared parent differs" in reason for reason in validate(record))
    record = qualified_record()
    quote = record["cases"]["native_quote_target"]
    quote["parent_text_sha256"] = DIGEST_B
    quote["observations"][0]["quoted_text_sha256"] = DIGEST_B
    assert any("declared parent digest" in reason for reason in validate(record))


@pytest.mark.parametrize("case", ["group_send_observed", "native_quote_target"])
def test_observation_before_send_refused(case):
    record = qualified_record()
    record["cases"][case]["observations"][0]["observed_ns"] = 1150
    assert any("observation predates send" in reason for reason in validate(record))


def test_independent_attempt_identity_is_required():
    record = qualified_record()
    record["cases"]["group_send_observed"]["ledger"]["event_id"] = "unrelated"
    assert any("independently attempted" in reason for reason in validate(record))


def test_native_ref_cannot_point_to_another_group():
    record = qualified_record()
    record["cases"]["native_quote_target"]["ledger"][
        "native_ref"
    ] = "lease:user:1:group:7:item:43"
    assert any(
        "channel/item identity disagree" in reason for reason in validate(record)
    )


def test_recipient_worker_must_be_independent():
    record = qualified_record()
    record["recipient_worker"]["pid"] = record["sender_worker"]["redrive_pid"]
    assert any("independent worker" in reason for reason in validate(record))


@pytest.mark.parametrize(
    "key,value",
    [
        ("exited_ns", None),
        ("exit_signal", None),
        ("redrive_started_ns", 1500),
        ("redrive_ready_ns", 1740),
    ],
)
def test_restart_worker_timestamps_fail_closed(key, value):
    record = qualified_record()
    record["sender_worker"][key] = value
    assert validate(record)


def test_transient_outside_confirmed_downtime_refused():
    record = qualified_record()
    record["cases"]["transient_worker_admission"]["recipient_send_ns"] = 1760
    assert any("worker is down" in reason for reason in validate(record))


def test_restart_ledger_must_match_original_reply():
    record = qualified_record()
    record["cases"]["restart_continuation"]["ledger"] = ledger()
    record["cases"]["restart_continuation"]["reused_native_ref"] = ledger()[
        "native_ref"
    ]
    assert any("original reply" in reason for reason in validate(record))
    record = qualified_record()
    record["cases"]["restart_continuation"]["ledger"] = None
    assert any("required" in reason for reason in validate(record))


def test_restart_reply_digest_must_match_original():
    record = qualified_record()
    record["cases"]["restart_continuation"]["reply_text_sha256"] = DIGEST_B
    assert any("reply digest differs" in reason for reason in validate(record))


def test_post_redrive_reply_retention_required():
    record = qualified_record()
    record["cases"]["restart_continuation"]["reply_retained_after_redrive"] = False
    assert any("retained reply" in reason for reason in validate(record))


def test_admission_after_replacement_start():
    record = qualified_record()
    record["cases"]["transient_worker_admission"]["journal_entry"]["admitted_ns"] = 1700
    assert any("admission predates" in reason for reason in validate(record))


def test_old_version_cannot_claim_v2_qualification():
    record = qualified_record()
    record["version"] = 1
    assert any("Unsupported evidence version" in reason for reason in validate(record))


def v2_record():
    record = qualified_record()
    del record["file_worker"]
    del record["cases"]["file_transfer"]
    record["version"] = 2
    return record


def test_v2_record_remains_valid_four_case_evidence():
    assert validate(v2_record()) == ()


def test_v2_record_cannot_carry_the_file_case():
    record = qualified_record()
    del record["file_worker"]
    record["version"] = 2
    assert any("All four required" in reason for reason in validate(record))


def test_unsupported_future_version_is_refused():
    record = qualified_record()
    record["version"] = 4
    assert any("Unsupported evidence version" in reason for reason in validate(record))


def test_v3_record_requires_the_file_case():
    record = qualified_record()
    del record["cases"]["file_transfer"]
    assert any("All five required" in reason for reason in validate(record))


def test_v2_record_requires_the_four_text_cases():
    record = v2_record()
    del record["cases"]["transient_worker_admission"]
    assert any("All four required" in reason for reason in validate(record))


def test_file_transfer_case_fields_are_pinned():
    record = qualified_record()
    cases = record["cases"]
    cases["file_transfer"]["received_protocol_note"] = "extra"
    assert any(
        "file_transfer: unexpected case fields" in reason for reason in validate(record)
    )
    record = qualified_record()
    del record["cases"]["file_transfer"]["received_entry"]
    assert any(
        "file_transfer: unexpected case fields" in reason for reason in validate(record)
    )


def test_file_byte_identity_is_required():
    record = qualified_record()
    record["cases"]["file_transfer"]["received_entry"]["file_sha256"] = DIGEST_A
    assert any(
        "admitted bytes differ from the staged bytes" in reason
        for reason in validate(record)
    )


def test_file_admitted_size_must_match_the_staged_size():
    record = qualified_record()
    record["cases"]["file_transfer"]["received_entry"]["size_bytes"] = FILE_SIZE - 1
    assert any(
        "admitted size differs from the staged size" in reason
        for reason in validate(record)
    )


def test_file_admission_must_be_live_bytes():
    record = qualified_record()
    record["cases"]["file_transfer"]["received_entry"]["provenance"] = "history"
    assert any(
        "recovered history never carries file bytes" in reason
        for reason in validate(record)
    )


def test_file_admission_on_another_channel_is_refused():
    record = qualified_record()
    record["cases"]["file_transfer"]["received_entry"]["channel"] = "group:8"
    assert any(
        "file_transfer: admission on another channel" in reason
        for reason in validate(record)
    )


def test_file_admission_must_be_a_file_event():
    record = qualified_record()
    record["cases"]["file_transfer"]["received_entry"]["event_kind"] = "message.created"
    assert any("must admit as a file event" in reason for reason in validate(record))


def test_file_admission_predating_send_is_refused():
    record = qualified_record()
    record["cases"]["file_transfer"]["received_entry"]["admitted_ns"] = 2455
    assert any("admission predates the send" in reason for reason in validate(record))


def test_file_sends_stay_within_the_sender_lifecycle():
    """Both file sends must fall inside the sender worker's lifetime.

    The file worker's own window already bounds each send; the sender's
    stop timestamp bounds them too, so evidence cannot show a sender
    sending after it stopped. The recipient admission keeps only its
    lower bound: an admission may land after the sender stopped.
    """
    record = qualified_record()
    record["sender_worker"]["stopped_ns"] = 2400
    refusals = validate(record)
    assert any(
        "file_transfer: send postdates the sender stop" in reason for reason in refusals
    )
    assert any(
        "file_transfer: oversize send postdates the sender stop" in reason
        for reason in refusals
    )


def test_durable_file_identities_are_required():
    """Both durable records must carry a nonempty event identity.

    A receipt or refusal whose event_id is None or empty keeps its key
    set and would otherwise pass as a complete durable record.
    """
    record = qualified_record()
    record["cases"]["file_transfer"]["received_entry"]["event_id"] = ""
    record["cases"]["file_transfer"]["oversize_refusal"]["event_id"] = None
    refusals = validate(record)
    assert any(
        "file_transfer received_entry: event identity required" in reason
        for reason in refusals
    )
    assert any(
        "file_transfer oversize_refusal: event identity required" in reason
        for reason in refusals
    )


def test_recorded_pass_must_match_the_recorded_evidence():
    """A pass claim contradicting its own evidence is refused.

    The recorded pass and the gate must never disagree silently: a record
    whose protocol, ledger acceptance, or ledger identity contradicts the
    pass claim cannot ship green through the offline gate.
    """
    record = qualified_record()
    record["cases"]["file_transfer"]["ledger"]["accepted"] = False
    assert any(
        "the recorded pass contradicts the recorded evidence" in reason
        for reason in validate(record)
    )
    record["cases"]["file_transfer"]["ledger"]["accepted"] = True
    record["cases"]["file_transfer"]["received_file_protocol"] = "smp"
    assert any(
        "the recorded pass contradicts the recorded evidence" in reason
        for reason in validate(record)
    )


def test_file_transfer_requires_the_xftp_path():
    record = qualified_record()
    record["cases"]["file_transfer"]["received_file_protocol"] = "smp"
    assert any(
        "only the native-XFTP transfer path" in reason for reason in validate(record)
    )


def test_file_transfer_requires_the_file_worker():
    record = qualified_record()
    del record["file_worker"]
    assert any("exactly the supported fields" in reason for reason in validate(record))


def test_file_worker_must_be_independent():
    record = qualified_record()
    record["file_worker"]["pid"] = record["recipient_worker"]["pid"]
    assert any(
        "file worker must be an independent process" in reason
        for reason in validate(record)
    )
    record["file_worker"]["pid"] = record["sender_worker"]["redrive_pid"]
    assert any(
        "file worker must be an independent process" in reason
        for reason in validate(record)
    )


def test_file_worker_must_follow_the_observer_window():
    record = qualified_record()
    record["file_worker"]["ready_ns"] = 2200
    assert any(
        "must follow the observer window" in reason for reason in validate(record)
    )


def test_file_stamps_must_sit_inside_the_file_worker_window():
    record = qualified_record()
    record["cases"]["file_transfer"]["send_ns"] = 2440
    assert any(
        "before the file worker was ready" in reason for reason in validate(record)
    )
    record = qualified_record()
    record["cases"]["file_transfer"]["oversize_refusal"]["admitted_ns"] = 2950
    assert any("after the file worker stopped" in reason for reason in validate(record))


def test_within_budget_file_must_fit_the_budget():
    record = qualified_record()
    record["cases"]["file_transfer"]["sent_file_size"] = FILE_BUDGET * 2
    record["cases"]["file_transfer"]["received_entry"]["size_bytes"] = FILE_BUDGET * 2
    assert any(
        "must stay within the recipient budget" in reason for reason in validate(record)
    )


def test_oversize_file_must_exceed_the_budget():
    record = qualified_record()
    record["cases"]["file_transfer"]["oversize_sent_file_size"] = FILE_SIZE
    record["cases"]["file_transfer"]["oversize_refusal"]["declared_size"] = FILE_SIZE
    assert any(
        "must exceed the recipient budget" in reason for reason in validate(record)
    )


def test_oversize_refusal_must_name_the_policy():
    record = qualified_record()
    record["cases"]["file_transfer"]["oversize_refusal"][
        "unavailable_reason"
    ] = "not_retained"
    assert any("must name the oversize policy" in reason for reason in validate(record))


def test_refusal_descriptor_must_name_the_sent_size():
    record = qualified_record()
    record["cases"]["file_transfer"]["oversize_refusal"]["declared_size"] = (
        OVERSIZE_SIZE - 1
    )
    assert any("must name the sent size" in reason for reason in validate(record))


def test_refusal_must_not_admit_bytes():
    record = qualified_record()
    refusal = record["cases"]["file_transfer"]["oversize_refusal"]
    refusal["file_sha256"] = DIGEST_F
    assert any(
        "oversize_refusal: unexpected fields" in reason for reason in validate(record)
    )


def test_receipt_must_not_carry_a_reason():
    record = qualified_record()
    receipt = record["cases"]["file_transfer"]["received_entry"]
    receipt["unavailable_reason"] = "oversized"
    assert any(
        "received_entry: unexpected fields" in reason for reason in validate(record)
    )


def test_receipt_and_refusal_stamps_require_the_file_window():
    record = qualified_record()
    record["cases"]["file_transfer"]["received_entry"]["admitted_ns"] = None
    assert any(
        "a monotonic timestamp is required" in reason for reason in validate(record)
    )


def test_recipient_budget_is_required():
    record = qualified_record()
    record["cases"]["file_transfer"]["max_recipient_attachment_bytes"] = None
    assert any(
        "recipient attachment budget is required" in reason
        for reason in validate(record)
    )


def test_oversize_ledger_identity_is_pinned_to_the_target():
    record = qualified_record()
    record["cases"]["file_transfer"]["oversize_ledger"]["channel"] = "group:7"
    assert any(
        "oversize ledger identity disagrees with the target" in reason
        for reason in validate(record)
    )


def test_file_send_predating_sender_readiness_is_refused():
    record = qualified_record()
    record["cases"]["file_transfer"]["send_ns"] = 1750
    assert any(
        "file_transfer: send predates sender readiness" in reason
        for reason in validate(record)
    )


def test_send_cannot_precede_sender_readiness():
    record = qualified_record()
    record["cases"]["group_send_observed"]["send_ns"] = 1090
    assert any(
        "send predates sender readiness" in reason for reason in validate(record)
    )


def test_reply_cannot_precede_parent_observation():
    record = qualified_record()
    record["cases"]["native_quote_target"]["send_ns"] = 1250
    record["cases"]["native_quote_target"]["observations"][0]["observed_ns"] = 1350
    assert any("predates parent observation" in reason for reason in validate(record))


def test_kill_must_follow_reply_observation():
    record = qualified_record()
    record["cases"]["restart_continuation"]["kill_ns"] = 1450
    assert any(
        "killed before reply observation" in reason for reason in validate(record)
    )

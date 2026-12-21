"""Exclusive native profile ownership and conservative queued-send deduplication."""

from __future__ import annotations

import json
import os
import sqlite3
import stat
import sys
from pathlib import Path
from typing import Any, Mapping
from uuid import uuid4

from medre.core.events.delivery import DeliveryAttemptProvenance


class ProfileLease:
    """Fence one native profile and retain its stable handoff namespace.

    Linux workers share an inherited open file description with the bridge.
    Closing the bridge's handle cannot revoke a surviving worker's lock.
    """

    def __init__(self, prefix: str) -> None:
        """Acquire both Linux fencing and the SQLite namespace before native use."""
        path = Path(prefix).resolve()
        path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        self.guard_fd: int | None = None
        if sys.platform.startswith("linux"):
            # The native worker inherits this open-file-description lock. If
            # the Python bridge dies, a surviving worker still fences profile
            # admission even though the bridge's SQLite transaction is gone.
            import fcntl

            guard = str(path) + ".medre-owner.lock"
            descriptor = os.open(
                guard,
                os.O_CREAT | os.O_RDWR | getattr(os, "O_NOFOLLOW", 0),
                0o600,
            )
            try:
                if not stat.S_ISREG(os.fstat(descriptor).st_mode):
                    raise RuntimeError("SimpleX ownership guard is not a regular file")
                os.fchmod(descriptor, 0o600)
                fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BaseException:
                os.close(descriptor)
                raise RuntimeError(
                    "SimpleX profile is owned by another process or unavailable"
                ) from None
            self.guard_fd = descriptor
        try:
            self.db = sqlite3.connect(
                str(path) + ".medre-owner.sqlite", timeout=0, isolation_level=None
            )
        except BaseException:
            self._release_guard()
            raise
        try:
            Path(str(path) + ".medre-owner.sqlite").chmod(0o600)
            self.db.execute(
                "CREATE TABLE IF NOT EXISTS profile (id INTEGER PRIMARY KEY CHECK(id=1), namespace TEXT NOT NULL)"
            )
            self.db.execute(
                "INSERT OR IGNORE INTO profile VALUES (1, ?)", (str(uuid4()),)
            )
            self.db.execute("BEGIN EXCLUSIVE")
            self.namespace = self.db.execute(
                "SELECT namespace FROM profile WHERE id=1"
            ).fetchone()[0]
        except Exception:
            self.db.close()
            self._release_guard()
            raise RuntimeError(
                "SimpleX profile is owned by another process or unavailable"
            ) from None

    def _release_guard(self) -> None:
        """Close this holder only; LOCK_UN would revoke every inherited holder.

        The guard file remains in place so subsequent owners lock the same
        inode. The kernel releases fencing after the last shared handle closes.
        """
        descriptor, self.guard_fd = self.guard_fd, None
        if descriptor is not None:
            os.close(descriptor)

    def close(self) -> None:
        """Release this owner without unlocking a surviving inherited worker."""
        try:
            self.db.close()
        finally:
            self._release_guard()


class HandoffLedger:
    def __init__(self, path: Path) -> None:
        path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        self.db = sqlite3.connect(path)
        path.chmod(0o600)
        self.db.execute("PRAGMA synchronous=FULL")
        self.db.execute(
            "CREATE TABLE IF NOT EXISTS handoffs (outbox TEXT NOT NULL, attempt INTEGER NOT NULL, request TEXT NOT NULL, native_id TEXT, staged_path TEXT, PRIMARY KEY(outbox, attempt))"
        )
        columns = {row[1] for row in self.db.execute("PRAGMA table_info(handoffs)")}
        if "staged_path" not in columns:
            # Ledgers written before the staged-source lifecycle carried
            # only the request and its native fact.
            self.db.execute("ALTER TABLE handoffs ADD COLUMN staged_path TEXT")

    def reserve(
        self,
        provenance: DeliveryAttemptProvenance,
        channel: str,
        text: str,
        *,
        reply_ref: str | None = None,
        fallback_text: str | None = None,
        content_ref: str | None = None,
    ) -> tuple[bool, str | None]:
        """Reserve unsent bytes or recover the same attempt's accepted native fact.

        Accepted provenance and destination stay immutable across rendering
        upgrades. A reservation without native acceptance never authorizes a
        second send, even when only the newly rendered text differs. A media
        send binds its retained content reference into the same sealed
        request: retries of one attempt re-stage the same durable bytes,
        never a re-resolved substitute.
        """
        import msgspec

        # Three-field entries stay byte-identical for ordinary text.
        # Native quotes bind target identity and fallback in the same sealed
        # request as channel and provenance, before any native command bytes.
        if (reply_ref is None) != (fallback_text is None):
            raise ValueError("SimpleX quote reference and fallback must be paired")
        fields = [msgspec.to_builtins(provenance), channel, text]
        if reply_ref is not None:
            fields.extend((reply_ref, fallback_text))
        if content_ref is not None:
            fields.append(content_ref)
        request = json.dumps(
            fields,
            sort_keys=True,
            separators=(",", ":"),
        )
        with self.db:
            row = self.db.execute(
                "SELECT request,native_id FROM handoffs WHERE outbox=? AND attempt=?",
                (provenance.outbox_id, provenance.attempt_number),
            ).fetchone()
            if row:
                if row[0] != request:
                    # A completed native handoff is authoritative for this
                    # exact attempt. A renderer upgrade may change its text,
                    # but must never trigger a second send. Unresolved
                    # reservations remain bound to their original bytes.
                    original_fields = json.loads(row[0])
                    current_fields = json.loads(request)
                    if row[1] is None or (
                        original_fields[:2] != current_fields[:2]
                        or original_fields[3:] != current_fields[3:]
                    ):
                        raise ValueError(
                            "SimpleX handoff provenance or content changed"
                        )
                return False, row[1]
            unresolved = self.db.execute(
                "SELECT 1 FROM handoffs WHERE outbox=?",
                (provenance.outbox_id,),
            ).fetchone()
            if unresolved:
                raise ValueError(
                    "SimpleX outbox has a prior handoff; inspect the native profile before retrying"
                )
            self.db.execute(
                "INSERT INTO handoffs VALUES (?,?,?,NULL,NULL)",
                (provenance.outbox_id, provenance.attempt_number, request),
            )
            return True, None

    def stage(self, provenance: DeliveryAttemptProvenance, staged_path: str) -> None:
        """Bind one staged send source to its unaccepted reservation.

        Written before any native command bytes: an uncertain submission
        leaves the row in the ledger, so the start sweep can later prove
        native ownership before reclaiming the file the worker may still
        be reading.
        """
        with self.db:
            self.db.execute(
                "UPDATE handoffs SET staged_path=? "
                "WHERE outbox=? AND attempt=? AND native_id IS NULL",
                (staged_path, provenance.outbox_id, provenance.attempt_number),
            )

    def release(self, provenance: DeliveryAttemptProvenance) -> str | None:
        """Undo only an unsubmitted reservation, never an accepted handoff.

        Returns the reservation's staged source path, if one was bound: the
        caller reclaims that file, which no native command ever named.
        """
        with self.db:
            row = self.db.execute(
                "SELECT staged_path FROM handoffs "
                "WHERE outbox=? AND attempt=? AND native_id IS NULL",
                (provenance.outbox_id, provenance.attempt_number),
            ).fetchone()
            self.db.execute(
                "DELETE FROM handoffs WHERE outbox=? AND attempt=? "
                "AND native_id IS NULL",
                (provenance.outbox_id, provenance.attempt_number),
            )
        return row[0] if row else None

    def staged_handoffs(self) -> list[tuple[str, int, str, str | None, str]]:
        """List every handoff row still carrying a staged source path."""
        return self.db.execute(
            "SELECT outbox, attempt, request, native_id, staged_path "
            "FROM handoffs WHERE staged_path IS NOT NULL"
        ).fetchall()

    def clear_stage(self, outbox: str, attempt: int) -> None:
        """Drop one row's staged path after its file left the disk."""
        with self.db:
            self.db.execute(
                "UPDATE handoffs SET staged_path=NULL WHERE outbox=? AND attempt=?",
                (outbox, attempt),
            )

    def accepted(self, provenance: DeliveryAttemptProvenance, native_id: str) -> None:
        with self.db:
            self.db.execute(
                "UPDATE handoffs SET native_id=? WHERE outbox=? AND attempt=? AND native_id IS NULL",
                (native_id, provenance.outbox_id, provenance.attempt_number),
            )

    def close(self) -> None:
        self.db.close()


class InboxLedger:
    """Retain processed native IDs independently of native timestamp ordering."""

    def __init__(self, path: Path, profile: str) -> None:
        self.db = sqlite3.connect(path)
        path.chmod(0o600)
        self.db.execute("PRAGMA synchronous=FULL")
        self.db.execute(
            "CREATE TABLE IF NOT EXISTS admitted (profile TEXT, channel TEXT, item INTEGER, PRIMARY KEY(profile, channel, item))"
        )
        self.db.execute(
            "CREATE TABLE IF NOT EXISTS baselines (profile TEXT, channel TEXT, PRIMARY KEY(profile, channel))"
        )
        # Mutations reuse the native item id, so they cannot share the
        # created-admission key: the revision column keeps replayed edits and
        # deletions idempotent without ever duplicating or backfilling the
        # original message.created row.
        self.db.execute(
            "CREATE TABLE IF NOT EXISTS mutations (profile TEXT, channel TEXT, item INTEGER, revision TEXT, PRIMARY KEY(profile, channel, item, revision))"
        )
        # Prior-visibility evidence for moderation recovery: only items
        # whose message.created decoded and admitted to core enter this
        # ledger. Baseline-suppressed rows and codec-excluded rows (link
        # previews, files) stay processed IDs without one, so a later
        # moderation cannot fabricate a deletion for an item core never
        # received.
        self.db.execute(
            "CREATE TABLE IF NOT EXISTS created (profile TEXT, channel TEXT, item INTEGER, PRIMARY KEY(profile, channel, item))"
        )
        # The edit resolution of a failed admission attempt: version key
        # and body persist before the first admission attempt so a restart
        # retries the same revision — and canonical UUID — instead of
        # re-resolving against a native store that advanced past it.
        self.db.execute(
            "CREATE TABLE IF NOT EXISTS pending_edits (profile TEXT, channel TEXT, item INTEGER, version_id INTEGER, version TEXT, PRIMARY KEY(profile, channel, item))"
        )
        # Marks that the mutation ledger's boundary is established: the
        # revisions the history carried at baseline (first use) or at an
        # upgrade of a pre-mutation checkpoint are sealed, not new. A
        # ledger that predates the marker replays its edit-shaped rows
        # into the upgrade boundary pass instead.
        self.db.execute(
            "CREATE TABLE IF NOT EXISTS mutation_boundaries (profile TEXT, channel TEXT, PRIMARY KEY(profile, channel))"
        )
        self.profile = profile

    def contains(self, channel: str, item: int) -> bool:
        return (
            self.db.execute(
                "SELECT 1 FROM admitted WHERE profile=? AND channel=? AND item=?",
                (self.profile, channel, item),
            ).fetchone()
            is not None
        )

    def created_seen(self, channel: str, item: int) -> bool:
        """Whether core admitted this item's original ``message.created``."""
        return (
            self.db.execute(
                "SELECT 1 FROM created WHERE profile=? AND channel=? AND item=?",
                (self.profile, channel, item),
            ).fetchone()
            is not None
        )

    def admitted(self, channel: str, item: int, *, created: bool = False) -> None:
        """Record one processed ID, plus its created admission when it admits."""
        with self.db:
            self.db.execute(
                "INSERT OR IGNORE INTO admitted VALUES (?,?,?)",
                (self.profile, channel, item),
            )
            if created:
                self.db.execute(
                    "INSERT OR IGNORE INTO created VALUES (?,?,?)",
                    (self.profile, channel, item),
                )

    def admitted_many(
        self, channel: str, items: list[int], *, created: list[int] | None = None
    ) -> None:
        """Commit one baseline or replay page atomically, not fsync per item.

        Recovered ``message.created`` admissions join the same page
        transaction through ``created`` so the created-admission ledger
        never trails the processed-ID write it belongs to.
        """
        with self.db:
            self.db.executemany(
                "INSERT OR IGNORE INTO admitted VALUES (?,?,?)",
                ((self.profile, channel, item) for item in items),
            )
            if created:
                self.db.executemany(
                    "INSERT OR IGNORE INTO created VALUES (?,?,?)",
                    ((self.profile, channel, item) for item in created),
                )

    def mutation_seen(self, channel: str, item: int, revision: str) -> bool:
        return (
            self.db.execute(
                "SELECT 1 FROM mutations WHERE profile=? AND channel=? AND item=? AND revision=?",
                (self.profile, channel, item, revision),
            ).fetchone()
            is not None
        )

    def pending_edit(self, channel: str, item: int) -> tuple[int, dict] | None:
        """The resolution persisted before a still-unsealed admission attempt."""
        row = self.db.execute(
            "SELECT version_id, version FROM pending_edits WHERE profile=? AND channel=? AND item=?",
            (self.profile, channel, item),
        ).fetchone()
        if row is None:
            return None
        return row[0], json.loads(row[1])

    def pending_edit_put(
        self, channel: str, item: int, version_id: int, version: Mapping[str, Any]
    ) -> None:
        """Persist one resolved edit revision ahead of its admission attempt.

        A failed admission, a crash, or a later restart retries this exact
        version — and therefore the same canonical UUID — even when the
        native store has since advanced the item past it.
        """
        with self.db:
            self.db.execute(
                "INSERT OR REPLACE INTO pending_edits VALUES (?,?,?,?,?)",
                (
                    self.profile,
                    channel,
                    item,
                    version_id,
                    json.dumps(version, sort_keys=True),
                ),
            )

    def pending_edit_clear(self, channel: str, item: int) -> None:
        """Drop one pending edit resolution; the caller records the evidence.

        A pending row is cleared when its stored revision sealed elsewhere
        (a stale resolution can never admit) or when the item's row turned
        deletion-shaped (a deletion ends the unadmitted edit). The clear is
        its own transaction, so the retirement survives an admission
        failure or a crash between the clear and the caller's next ledger
        write.
        """
        with self.db:
            self.db.execute(
                "DELETE FROM pending_edits WHERE profile=? AND channel=? AND item=?",
                (self.profile, channel, item),
            )

    def _resolve_pending(self, channel: str, items: list[int]) -> None:
        self.db.executemany(
            "DELETE FROM pending_edits WHERE profile=? AND channel=? AND item=?",
            ((self.profile, channel, item) for item in items),
        )

    def mutation_boundary(self, channel: str) -> bool:
        """Whether the mutation ledger's upgrade boundary is established."""
        return (
            self.db.execute(
                "SELECT 1 FROM mutation_boundaries WHERE profile=? AND channel=?",
                (self.profile, channel),
            ).fetchone()
            is not None
        )

    def establish_mutation_boundary(self, channel: str) -> None:
        with self.db:
            self.db.execute(
                "INSERT OR IGNORE INTO mutation_boundaries VALUES (?,?)",
                (self.profile, channel),
            )

    def mutation_admitted(
        self, channel: str, item: int, revision: str, *, consume_item: bool
    ) -> None:
        """Seal one revision and consume the item ID in a single commit.

        Splitting the writes lets a crash land the revision while leaving
        the item unconsumed; the replay guard would then drop the mutation
        event before core admission ever saw it. Consuming the item ID
        retires the edit's pending resolution in the same transaction: an
        admitted mutation seals, and a sealed mutation never retries.
        """
        with self.db:
            self.db.execute(
                "INSERT OR IGNORE INTO mutations VALUES (?,?,?,?)",
                (self.profile, channel, item, revision),
            )
            if consume_item:
                self.db.execute(
                    "INSERT OR IGNORE INTO admitted VALUES (?,?,?)",
                    (self.profile, channel, item),
                )
                self._resolve_pending(channel, [item])

    def mutation_admitted_many(
        self, channel: str, revisions: list[tuple[int, str]], *, consume_item: bool
    ) -> None:
        """Seal one history page's completed revisions in one commit.

        Recovery batches like ``admitted_many``: the ledger runs with
        ``synchronous=FULL``, so a page of mutations must not pay one
        synchronous commit per row. A crash lands none of the page's
        seals, and replay re-admits their events under the same canonical
        UUIDs before resealing. Live ingress keeps the per-record
        transaction of ``mutation_admitted``.
        """
        if not revisions:
            return
        with self.db:
            self.db.executemany(
                "INSERT OR IGNORE INTO mutations VALUES (?,?,?,?)",
                (
                    (self.profile, channel, item, revision)
                    for item, revision in revisions
                ),
            )
            if consume_item:
                self.db.executemany(
                    "INSERT OR IGNORE INTO admitted VALUES (?,?,?)",
                    ((self.profile, channel, item) for item, _ in revisions),
                )
                self._resolve_pending(channel, [item for item, _ in revisions])

    def initialized(self, channel: str) -> bool:
        return (
            self.db.execute(
                "SELECT 1 FROM baselines WHERE profile=? AND channel=?",
                (self.profile, channel),
            ).fetchone()
            is not None
        )

    def initialize(self, channel: str) -> None:
        with self.db:
            self.db.execute(
                "INSERT OR IGNORE INTO baselines VALUES (?,?)", (self.profile, channel)
            )

    def close(self) -> None:
        self.db.close()

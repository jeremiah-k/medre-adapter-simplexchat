"""SimpleX chat declaration: profile databases, ledgers, and the flock guard.

Layout contract read from this distribution: the native SDK derives the agent
database ``<prefix>_agent.db`` and chat database ``<prefix>_chat.db`` from the
configured ``database_prefix``; the bridge keeps its handoff and inbox ledgers
beside them in ``state_dir`` and fences the profile with a flock guard file
whose inode is intentionally retained after release. This module mirrors that
contract without importing the transport SDK, per the seam contract in
``medre.maintenance.stopped_declare``.
"""

from __future__ import annotations

import sqlite3
from pathlib import Path

from medre.maintenance.stopped_declare import (
    DeclaredFile,
    LocalExclusion,
    ProviderCoverage,
    StoppedStateDeclaration,
    declared,
)

_GUARD_SUFFIX = ".medre-owner.lock"
_NAMESPACE_SUFFIX = ".medre-owner.sqlite"


def _missing_staged_sources(ledger: Path) -> frozenset[str]:
    """Staged paths the handoff ledger names whose files are gone.

    The ledger keeps the staged source path of every accepted handoff
    whose native item may still read it. A path that no longer exists is
    required capture state that cannot be selected, so the caller refuses
    capture instead of silently omitting it; an unreadable ledger is the
    same refusal, never a pass.
    """
    if not ledger.is_file():
        return frozenset()
    try:
        # A file URI must percent-encode the path: a state directory whose
        # name carries characters a URI reserves (`?`, `#`, `%`, spaces)
        # would otherwise truncate or split the path at the reserved
        # character and read a nonexistent ledger.
        connection = sqlite3.connect(ledger.resolve().as_uri() + "?mode=ro", uri=True)
        try:
            rows = connection.execute(
                "SELECT staged_path FROM handoffs WHERE staged_path IS NOT NULL"
            ).fetchall()
        finally:
            connection.close()
    except sqlite3.OperationalError as exc:
        # A ledger written before the staged-source lifecycle carries no
        # handoffs table or no staged_path column: it pins no sources.
        # Any other unreadable ledger is the loud refusal, never a pass.
        message = str(exc)
        if "no such table" in message or "no such column" in message:
            return frozenset()
        return frozenset({str(ledger)})
    except sqlite3.Error:
        return frozenset({str(ledger)})
    return frozenset(
        path for (path,) in rows if isinstance(path, str) and not Path(path).exists()
    )


class SimplexChatStoppedState:
    """Provider-owned declaration of one configured native profile."""

    provider = "simplexchat"

    def coverage(self, config: object, *, adapter_id: str) -> ProviderCoverage:
        """Declare every identity-bearing file of the configured profile.

        Staged outbound sources are declared as required files beside the
        ledgers that pin them: an accepted handoff whose native item still
        sits in ``sndStored`` keeps its background sender reading the
        staged file after restore, while the accepted ledger entry bars
        resubmission — a capture without the source would restore a
        profile that can neither finish that transfer nor send again.
        """
        prefix = getattr(config, "database_prefix", "")
        state_dir = getattr(config, "state_dir", "")
        if not prefix or not state_dir:
            return declared(
                provider=self.provider,
                adapter_id=adapter_id,
                files=(),
                state_class="unsupported",
                notes=("database_prefix and state_dir must be configured",),
            )
        if getattr(config, "database_key", ""):
            # SQLCipher databases cannot pass the generic SQLite integrity
            # backup; only a provider-produced consistent export is coherent.
            return declared(
                provider=self.provider,
                adapter_id=adapter_id,
                files=(),
                state_class="unsupported",
                notes=(
                    "encrypted native profile requires a coherent provider "
                    "export with its adapter ledgers; automatic planning is refused",
                ),
            )
        files = [
            DeclaredFile(
                Path(state_dir) / "handoffs.sqlite",
                "adapter_ledger",
                "sqlite",
                purpose="queued-send dedup ledger",
            ),
            DeclaredFile(
                Path(state_dir) / "inbox.sqlite",
                "adapter_ledger",
                "sqlite",
                purpose="inbound dedup ledger",
            ),
            DeclaredFile(
                Path(prefix + _NAMESPACE_SUFFIX),
                "adapter_ledger",
                "sqlite",
                purpose="profile handoff namespace",
            ),
            DeclaredFile(
                Path(prefix + _GUARD_SUFFIX),
                "native_identity",
                "opaque",
                purpose="ownership guard inode; bytes are not a live lock",
            ),
            DeclaredFile(
                Path(prefix + "_agent.db"),
                "native_identity",
                "sqlite",
                purpose="native agent database (connections, identity)",
            ),
            DeclaredFile(
                Path(prefix + "_chat.db"),
                "native_identity",
                "sqlite",
                purpose="native chat database (profile, contacts, groups)",
            ),
        ]
        # Staged outbound sources live one private directory per send under
        # attachments/snd; each existing source is required capture state.
        # Enumeration is truthful, not cached: a directory that cannot be
        # listed must refuse capture loudly instead of silently omitting a
        # source an accepted handoff still reads. The handoff ledger is
        # cross-checked the same way: a source a ledger row still names is
        # required even though its file is gone, and coverage refuses
        # rather than declaring a state that cannot resume the transfer.
        missing = _missing_staged_sources(Path(state_dir) / "handoffs.sqlite")
        if missing:
            return declared(
                provider=self.provider,
                adapter_id=adapter_id,
                files=(),
                state_class="unsupported",
                notes=(
                    "accepted handoffs name staged sources that no longer "
                    "exist: " + ", ".join(sorted(missing)),
                    "repair or clear the handoff ledger before capture",
                ),
            )
        staged_root = Path(state_dir) / "attachments" / "snd"
        if staged_root.is_dir():
            for group in sorted(staged_root.iterdir()):
                if not group.is_dir():
                    continue
                for source in sorted(group.iterdir()):
                    if source.is_file():
                        files.append(
                            DeclaredFile(
                                source,
                                "adapter_ledger",
                                "opaque",
                                purpose="staged outbound source native "
                                "processing still reads for an accepted handoff",
                            )
                        )
        notes = [
            "copied guard bytes never establish a live lock after restore; "
            "the next owner re-fences through the same inode",
            "another host with the same native profile cannot be excluded locally",
            "receive and spill attachment scratch is disposable and is never selected",
        ]
        if getattr(config, "native_cache_dir", ""):
            notes.append(
                "the configured native cache directory is disposable and is "
                "never selected"
            )
        return declared(
            provider=self.provider,
            adapter_id=adapter_id,
            files=files,
            notes=notes,
        )

    def resolve_coverage(self, config: object, *, adapter_id: str) -> ProviderCoverage:
        """Re-enumerate coverage while the capture guard is retained.

        The core direct-capture flow retains this adapter's flock guard
        before calling the resolver, so this enumeration runs while the
        guard excludes any local owner for the whole capture: a send
        accepted between a preview enumeration and the exclusion could
        otherwise stage a source the selected files never name. The
        supported-exclusion refusals (a missing ``database_prefix``) are
        this method's own ``ValueError`` — the same CLI refusal the
        preview-based unsupported verdict produced, from the exclusion
        seam instead.
        """
        return self.coverage(config, adapter_id=adapter_id)

    def local_exclusion(self, config: object, *, adapter_id: str) -> LocalExclusion:
        """Reuse this adapter's own flock guard; never create or seize it.

        The runtime acquires this flock before every profile admission, so
        holding it retains exclusion from any local owner for the whole
        capture. flock and SQLite locks are independent families, so the held
        guard does not block SQLite backup of the captured files.
        """
        prefix = getattr(config, "database_prefix", "")
        if not prefix:
            raise ValueError("simplexchat database_prefix must be configured")
        exclusion = LocalExclusion(self.provider, note="uninitialized")
        exclusion.retain_flock(
            Path(prefix + _GUARD_SUFFIX), purpose="profile ownership guard"
        )
        exclusion.note = (
            "local flock exclusion retained for the capture duration; other "
            "hosts are not covered"
        )
        return exclusion


def declaration() -> StoppedStateDeclaration:
    """Return the provider-owned declaration for stopped-state planning."""
    return SimplexChatStoppedState()

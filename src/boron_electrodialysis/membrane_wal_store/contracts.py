"""Contracts for SQLite WAL membrane revision ledger and rollback receipts."""

from __future__ import annotations

from dataclasses import dataclass, field

from boron_electrodialysis.stack_shard_merge.contracts import ExactStackAccumulator


class StoreError(RuntimeError):
    """Base error for membrane WAL ledger operations."""


class RevisionConflictError(StoreError):
    """Raised when optimistic concurrency expected_revision fails."""


class EpochConflictError(RevisionConflictError):
    """Raised when a write carries a stale branch-generation (epoch) fence.

    A rollback that crosses branch history opens a new ledger epoch. Writers
    still bound to the previous generation are rejected instead of leaking
    late old-version data into the new branch.
    """


@dataclass(frozen=True)
class CommitReceipt:
    """Receipt returned after committing or replaying a stack batch key."""

    batch_key: str
    revision: int
    idempotent_replay: bool
    cell_count: int
    exact_signature: tuple[int, str, str, str, str, str, str]
    weights: tuple[float, float, float]
    quarantined_stacks: tuple[str, ...] = field(default_factory=tuple)
    epoch: int = 1

    def to_dict(self) -> dict[str, object]:
        """Serialize commit receipt for HTTP and CLI responses."""
        return {
            "batch_key": self.batch_key,
            "revision": self.revision,
            "epoch": self.epoch,
            "idempotent_replay": self.idempotent_replay,
            "cell_count": self.cell_count,
            "exact_signature": list(self.exact_signature),
            "weights": list(self.weights),
            "quarantined_stacks": list(self.quarantined_stacks),
        }


@dataclass(frozen=True)
class RetractionReceipt:
    """Receipt produced when a previously committed stack batch is retracted."""

    batch_key: str
    original_revision: int
    retraction_revision: int
    retracted_shard: ExactStackAccumulator
    reason: str
    deactivated_hold_stacks: tuple[str, ...] = field(default_factory=tuple)
    epoch: int = 1

    def to_dict(self) -> dict[str, object]:
        """Serialize retraction metadata."""
        return {
            "batch_key": self.batch_key,
            "original_revision": self.original_revision,
            "retraction_revision": self.retraction_revision,
            "epoch": self.epoch,
            "retracted_cell_count": self.retracted_shard.count,
            "deactivated_hold_stacks": list(self.deactivated_hold_stacks),
            "reason": self.reason,
        }


@dataclass(frozen=True)
class RollbackReceipt:
    """Receipt produced when rolling back to an earlier membrane revision."""

    previous_revision: int
    target_revision: int
    isolated_commits: int
    isolated_holds: int
    restored_weights: tuple[float, float, float]
    epoch: int = 1
    restored_commits: int = 0
    restored_holds: int = 0

    def to_dict(self) -> dict[str, object]:
        """Serialize rollback diagnostics."""
        return {
            "previous_revision": self.previous_revision,
            "target_revision": self.target_revision,
            "isolated_commits": self.isolated_commits,
            "isolated_holds": self.isolated_holds,
            "restored_commits": self.restored_commits,
            "restored_holds": self.restored_holds,
            "epoch": self.epoch,
            "restored_weights": list(self.restored_weights),
        }


@dataclass(frozen=True)
class LedgerStateSnapshot:
    """Summary of active revisions, commits, and active fouling holds."""

    active_revision: int
    total_active_commits: int
    active_holds: tuple[dict[str, object], ...]
    revisions: tuple[dict[str, object], ...]
    epoch: int = 1

    def to_dict(self) -> dict[str, object]:
        """Serialize ledger state snapshot."""
        return {
            "active_revision": self.active_revision,
            "epoch": self.epoch,
            "total_active_commits": self.total_active_commits,
            "active_holds": list(self.active_holds),
            "revisions": list(self.revisions),
        }

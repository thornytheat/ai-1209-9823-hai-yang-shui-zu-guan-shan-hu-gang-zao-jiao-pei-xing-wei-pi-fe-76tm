"""Data contracts and concurrency exceptions for SQLite WAL aquarium revision storage."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


class OptimisticConflictError(RuntimeError):
    """Raised when BEGIN IMMEDIATE detects a concurrent revision or fence mismatch."""


class CommitVoidedError(OptimisticConflictError):
    """Raised when an idempotency key replays a commit invalidated by rollback/retraction.

    The referenced branch is terminal (``rolled_back`` or ``retracted``), so the
    replay must not receive a fresh success receipt against the dead branch. The
    caller must mint a new idempotency key and submit against the current fence.
    """


# Backwards-friendly aliases for callers that name the exception after the record state.
VoidedCommitError = CommitVoidedError
VoidedBranchError = CommitVoidedError
RolledBackCommitError = CommitVoidedError
TerminalCommitError = CommitVoidedError


class IdempotencyConflictError(ValueError):
    """Raised when an idempotency key is reused with a conflicting payload digest."""


class RevisionNotFoundError(KeyError):
    """Raised when a requested tank revision or commit record does not exist."""


@dataclass(frozen=True)
class RevisionSnapshot:
    """Persisted checkpoint of ranker weights, guild digest, and fence epoch."""

    tank_id: str
    revision_id: int
    parent_revision: int | None
    fence_epoch: int
    step_index: int
    weights: tuple[float, ...]
    guild_digest: str
    is_active: bool
    created_at_ms: int


@dataclass(frozen=True)
class CommitBatchRecord:
    """Idempotent commit audit record for a microbatch cycle."""

    idempotency_key: str
    tank_id: str
    revision_id: int
    fence_epoch: int
    payload_digest: str
    guild_ids: tuple[str, ...]
    status: str  # "committed" | "retracted" | "rolled_back"
    deduplicated: bool
    created_at_ms: int


@dataclass(frozen=True)
class BleachHoldRecord:
    """Quarantine or retraction audit hold recorded in bleach_holds."""

    hold_id: int
    tank_id: str
    revision_id: int
    guild_id: str
    reason: str
    severity: str
    active: bool
    created_at_ms: int


@dataclass(frozen=True)
class RetractionReceipt:
    """Result of retracting a committed shard from the WAL ledger."""

    tank_id: str
    idempotency_key: str
    retracted_revision_id: int
    active_fence_epoch: int
    guild_ids: tuple[str, ...]
    retracted_payload: list[dict[str, Any]]
    reason: str


@dataclass(frozen=True)
class RollbackReceipt:
    """Result of rolling back a tank to an earlier checkpoint under a fresh fence epoch."""

    tank_id: str
    from_revision: int
    restored_revision: int
    previous_fence_epoch: int
    new_fence_epoch: int
    invalidated_revisions: tuple[int, ...]
    invalidated_commits: tuple[str, ...]
    restored_snapshot: RevisionSnapshot
    reason: str


@dataclass(frozen=True)
class HoldCleanupReport:
    """Result of sweeping active bleach holds bound to rollback-invalidated revisions."""

    tank_id: str | None
    released_hold_ids: tuple[int, ...]
    released_count: int
    remaining_active_count: int
    invalid_revision_count: int
    criteria: str = "holds bound to revisions with is_active=0 or missing revisions"

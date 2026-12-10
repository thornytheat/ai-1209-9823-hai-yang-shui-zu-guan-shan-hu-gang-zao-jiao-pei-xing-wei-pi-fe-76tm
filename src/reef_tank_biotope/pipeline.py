"""End-to-end stateful reef biotope alignment pipeline coordinating all domain modules."""

from __future__ import annotations

import hashlib
import json
from typing import Any, Mapping, Sequence

from reef_tank_biotope.aquarium_wal_store import (
    AquariumWalStore,
    CommitVoidedError,
    OptimisticConflictError,
    RevisionSnapshot,
)
from reef_tank_biotope.biotope_rank_step import (
    BiotopeRankStepper,
    RankerPolicy,
    RankGradientAccumulator,
    RankModelState,
    RevisionFenceError,
)
from reef_tank_biotope.bleach_drift_gate import BleachDriftGate, DriftGatePolicy, StaleRevisionError
from reef_tank_biotope.coral_guild_reduce import CoralGuildReducer, QuantizedGuildAccumulator
from reef_tank_biotope.reef_parity_probe import ReefParityProbe, generate_synthetic_colonies
from reef_tank_biotope.salinity_par_norm import GuildHabitatProfile, SalinityParNormalizer
from reef_tank_biotope.tank_spec_ingest import (
    ColonyCandidate,
    GallerySliceRequest,
    TankSpecIngestor,
    candidate_from_mapping,
    candidate_to_mapping,
)


class ReefBiotopePipeline:
    """Stateful coordinator combining ingestion, normalization, exact reduction, gating, ranking, and WAL."""

    def __init__(
        self,
        db_path: str = ":memory:",
        feature_dim: int = 4,
        drift_policy: DriftGatePolicy | None = None,
        ranker_policy: RankerPolicy | None = None,
    ) -> None:
        self._feature_dim = feature_dim
        self._store = AquariumWalStore(db_path=db_path)
        self._ingestor = TankSpecIngestor()
        self._normalizer = SalinityParNormalizer()
        self._reducer = CoralGuildReducer()
        self._drift_policy = drift_policy or DriftGatePolicy()
        self._stepper = BiotopeRankStepper(policy=ranker_policy or RankerPolicy())
        self._gates: dict[str, BleachDriftGate] = {}
        self._states: dict[str, RankModelState] = {}
        self._guild_accs: dict[str, dict[str, QuantizedGuildAccumulator]] = {}
        self._inflight_grad_accs: dict[str, RankGradientAccumulator] = {}

    @property
    def store(self) -> AquariumWalStore:
        return self._store

    def close(self) -> None:
        self._store.close()

    def _sync_tank_runtime(self, tank_id: str) -> RevisionSnapshot:
        snap = self._store.ensure_tank_initialized(tank_id, tuple(0.25 for _ in range(self._feature_dim)))
        if tank_id not in self._gates:
            gate = BleachDriftGate(policy=self._drift_policy)
            gate.advance_fence(snap.revision_id, snap.fence_epoch)
            self._gates[tank_id] = gate
        if tank_id not in self._states:
            self._states[tank_id] = RankModelState(
                tank_id=tank_id,
                husbandry_revision=snap.revision_id,
                fence_epoch=snap.fence_epoch,
                step_index=snap.step_index,
                weights=snap.weights,
            )
        self._guild_accs.setdefault(tank_id, {})
        return snap

    def _reduce_candidates(
        self,
        tank_id: str,
        cutoff_day: int,
        candidates: Sequence[ColonyCandidate],
        microbatch_size: int = 4,
    ) -> tuple[dict[str, QuantizedGuildAccumulator], int, list[dict[str, Any]]]:
        ingested = self._ingestor.ingest_slice(
            GallerySliceRequest(
                tank_id=tank_id,
                cutoff_day=cutoff_day,
                candidates=tuple(candidates),
                expected_feature_dim=self._feature_dim,
            )
        )
        sub_slices = self._ingestor.partition_microbatches(ingested, microbatch_size) if ingested.active_candidates else []

        merged_profiles: dict[str, GuildHabitatProfile] = {}
        merged_global: GuildHabitatProfile | None = None
        for sub in sub_slices:
            sub_g = self._normalizer.build_profile("__global__", sub.active_candidates)
            merged_global = sub_g if merged_global is None else self._normalizer.merge_profiles(merged_global, sub_g)
            grouped: dict[str, list[ColonyCandidate]] = {}
            for row in sub.active_candidates:
                grouped.setdefault(row.guild_id, []).append(row)
            for gid, rows in grouped.items():
                part = self._normalizer.build_profile(gid, rows)
                merged_profiles[gid] = part if gid not in merged_profiles else self._normalizer.merge_profiles(merged_profiles[gid], part)

        shard_maps = [
            self._reducer.reduce_to_accumulators(
                self._normalizer.normalize_slice(sub, reference_profiles=merged_profiles, global_reference=merged_global).normalized_colonies
            )
            for sub in sub_slices
        ]
        accs = self._reducer.merge_accumulator_maps(*shard_maps)
        return accs, len(sub_slices), [candidate_to_mapping(c) for c in ingested.active_candidates]

    @staticmethod
    def _compute_payload_digest(tank_id: str, cutoff_day: int, rows: Sequence[Mapping[str, Any]]) -> str:
        encoded = json.dumps({"tank_id": tank_id, "cutoff_day": cutoff_day, "candidates": list(rows)}, separators=(",", ":"), sort_keys=True)
        return hashlib.sha256(encoded.encode("utf-8")).hexdigest()

    def commit_batch(
        self,
        tank_id: str,
        idempotency_key: str,
        expected_revision: int,
        cutoff_day: int,
        raw_candidates: Sequence[Mapping[str, Any] | ColonyCandidate],
        microbatch_size: int = 4,
        expected_fence_epoch: int | None = None,
        fence_epoch: int | None = None,
    ) -> dict[str, Any]:
        """Commit one sharded microbatch cycle atomically with exact alignment and WAL fencing.

        External version adjudication
        -----------------------------
        After a rollback the tank's ``fence_epoch`` is monotonically incremented
        and the active revision pointer moves back. A lagging writer that captured
        the pre-rollback version must echo that observed fence token via
        ``expected_fence_epoch`` (or the ``fence_epoch`` alias, matching the HTTP
        JSON field). The token is enforced against the authoritative WAL fence:
        a stale epoch (even when the revision number coincides with the restored
        checkpoint) raises :class:`OptimisticConflictError` and nothing is
        persisted. Omitting the token keeps the legacy same-process behaviour of
        fencing against the runtime's current epoch; the explicit
        ``expected_revision`` optimistic check still applies.
        """
        snap = self._sync_tank_runtime(tank_id)
        if expected_fence_epoch is None and fence_epoch is not None:
            expected_fence_epoch = fence_epoch
        enforced_fence_epoch = snap.fence_epoch if expected_fence_epoch is None else int(expected_fence_epoch)
        if enforced_fence_epoch < 0:
            raise ValueError("expected_fence_epoch must be a non-negative integer")
        # A replay of a terminal (rollback-voided/retracted) key is classified as
        # a voided replay before token staleness so callers always get the canonical
        # "use a new key" receipt; the WAL transaction repeats the check authoritatively.
        stored_status = self._store.get_commit_status(tank_id, idempotency_key)
        if stored_status in ("rolled_back", "retracted"):
            raise CommitVoidedError(
                f"Idempotency key {idempotency_key!r} is terminal status {stored_status!r} for tank "
                f"{tank_id!r}; its branch is no longer active after rollback/retraction. Resubmit the "
                "batch with a new idempotency_key and the current expected_revision/fence_epoch."
            )
        if expected_fence_epoch is not None and enforced_fence_epoch != snap.fence_epoch:
            # Fast fail before the expensive alignment work; the WAL transaction
            # repeats the check authoritatively under BEGIN IMMEDIATE.
            raise OptimisticConflictError(
                f"Fence epoch mismatch for tank {tank_id!r}: "
                f"expected={enforced_fence_epoch}, active={snap.fence_epoch}. "
                "The captured version predates the latest rollback fence; refresh "
                "the revision/fence token and resubmit under a new idempotency key."
            )
        candidates = [c if isinstance(c, ColonyCandidate) else candidate_from_mapping(c) for c in raw_candidates]
        batch_accs, mb_count, serialized = self._reduce_candidates(tank_id, cutoff_day, candidates, microbatch_size)
        payload_digest = self._compute_payload_digest(tank_id, cutoff_day, serialized)

        merged_accs = self._reducer.merge_accumulator_maps(self._guild_accs[tank_id], batch_accs)
        digest = self._reducer.finalize_digest(tank_id=tank_id, accumulators=merged_accs)

        gate, state = self._gates[tank_id], self._states[tank_id]
        bundle = gate.evaluate_digest(digest, husbandry_revision=state.husbandry_revision, fence_epoch=state.fence_epoch)

        grad_acc = self._stepper.start_accumulator(state)
        self._inflight_grad_accs[tank_id] = grad_acc
        for gid in sorted(digest.guild_summaries):
            self._stepper.accumulate_guild_subset(state, grad_acc, {gid: digest.guild_summaries[gid]}, bundle)
        next_state, step_receipt = self._stepper.apply_accumulated_step(state, grad_acc, next_revision=snap.revision_id + 1)

        commit_record, new_snap = self._store.commit_revision(
            tank_id=tank_id,
            idempotency_key=idempotency_key,
            expected_revision=expected_revision,
            expected_fence_epoch=enforced_fence_epoch,
            payload_digest=payload_digest,
            guild_ids=sorted(batch_accs.keys()),
            shard_payload=serialized,
            new_state=next_state,
            guild_digest=digest.canonical_digest,
            gated_bundle=bundle,
        )
        if not commit_record.deduplicated:
            self._guild_accs[tank_id] = merged_accs
            self._states[tank_id] = RankModelState(
                tank_id=tank_id,
                husbandry_revision=new_snap.revision_id,
                fence_epoch=new_snap.fence_epoch,
                step_index=new_snap.step_index,
                weights=new_snap.weights,
                last_grad_norm=step_receipt.clipped_grad_norm,
                last_effective_lr=step_receipt.effective_lr,
            )
            gate.advance_fence(new_snap.revision_id, new_snap.fence_epoch)

        return {
            "tank_id": tank_id,
            "idempotency_key": commit_record.idempotency_key,
            "deduplicated": commit_record.deduplicated,
            "revision_id": new_snap.revision_id,
            "fence_epoch": new_snap.fence_epoch,
            "step_index": new_snap.step_index,
            "microbatches_processed": mb_count,
            "active_colonies": digest.total_active_colonies,
            "guild_digest": new_snap.guild_digest,
            "weights": list(new_snap.weights),
            "quarantined_guilds": list(bundle.quarantined_guilds),
            "attenuated_guilds": list(bundle.attenuated_guilds),
            "effective_weights": dict(bundle.effective_weights),
        }

    def list_revisions(self, tank_id: str) -> dict[str, Any]:
        snap = self._sync_tank_runtime(tank_id)
        return {
            "tank_id": tank_id,
            "active_revision": snap.revision_id,
            "fence_epoch": snap.fence_epoch,
            "active_weights": list(snap.weights),
            "revisions": [
                {
                    "revision_id": r.revision_id,
                    "parent_revision": r.parent_revision,
                    "fence_epoch": r.fence_epoch,
                    "step_index": r.step_index,
                    "weights": list(r.weights),
                    "guild_digest": r.guild_digest,
                    "is_active": r.is_active,
                }
                for r in self._store.list_revisions(tank_id)
            ],
            "holds": [
                {
                    "hold_id": h.hold_id,
                    "revision_id": h.revision_id,
                    "guild_id": h.guild_id,
                    "reason": h.reason,
                    "severity": h.severity,
                    "active": h.active,
                }
                for h in self._store.list_holds(tank_id)
            ],
        }

    def cleanup_invalid_holds(self, tank_id: str | None = None) -> dict[str, Any]:
        """Release stale bleach holds on rollback-invalidated branches.

        Holds bound to revisions with ``is_active = 0`` (or missing revisions)
        are soft-deactivated; holds on the active/valid branch are retained so
        quarantine isolation stays in force. Returns an audit summary.
        """
        report = self._store.release_invalid_holds(tank_id=tank_id)
        return {
            "tank_id": report.tank_id,
            "released_count": report.released_count,
            "released_hold_ids": list(report.released_hold_ids),
            "remaining_active_count": report.remaining_active_count,
            "invalid_revision_count": report.invalid_revision_count,
            "criteria": report.criteria,
        }

    # Operator-facing aliases matching the incident vocabulary ("release pending holds").
    release_invalid_holds = cleanup_invalid_holds
    cleanup_holds = cleanup_invalid_holds
    release_holds = cleanup_invalid_holds
    cleanup_stale_holds = cleanup_invalid_holds
    release_stale_holds = cleanup_invalid_holds

    def rollback(self, tank_id: str, target_revision: int, reason: str = "operator_rollback") -> dict[str, Any]:
        """Roll back to target_revision and fence all downstream accumulators across modules."""
        self._sync_tank_runtime(tank_id)
        receipt = self._store.rollback_to_revision(tank_id=tank_id, target_revision=target_revision, reason=reason)
        self._gates[tank_id].reset_for_rollback(receipt.restored_revision, receipt.new_fence_epoch)

        ckpt = RankModelState(
            tank_id=tank_id,
            husbandry_revision=receipt.restored_snapshot.revision_id,
            fence_epoch=receipt.previous_fence_epoch,
            step_index=receipt.restored_snapshot.step_index,
            weights=receipt.restored_snapshot.weights,
        )
        self._states[tank_id] = self._stepper.restore_state_with_new_fence(ckpt, receipt.new_fence_epoch)
        self._inflight_grad_accs.pop(tank_id, None)

        rebuilt: dict[str, QuantizedGuildAccumulator] = {}
        for _key, raw_rows in self._store.list_active_commit_payloads(tank_id):
            part_accs, _, _ = self._reduce_candidates(tank_id, 10_000, [candidate_from_mapping(r) for r in raw_rows])
            rebuilt = self._reducer.merge_accumulator_maps(rebuilt, part_accs)
        self._guild_accs[tank_id] = rebuilt

        return {
            "tank_id": tank_id,
            "from_revision": receipt.from_revision,
            "restored_revision": receipt.restored_revision,
            "previous_fence_epoch": receipt.previous_fence_epoch,
            "new_fence_epoch": receipt.new_fence_epoch,
            "invalidated_revisions": list(receipt.invalidated_revisions),
            "invalidated_commits": list(receipt.invalidated_commits),
            "restored_weights": list(receipt.restored_snapshot.weights),
            "reason": receipt.reason,
        }

    def retract_batch(self, tank_id: str, idempotency_key: str, reason: str = "late_guild_retraction") -> dict[str, Any]:
        """Retract a committed shard using exact Fraction subtraction and update active digest."""
        self._sync_tank_runtime(tank_id)
        receipt = self._store.retract_commit(tank_id=tank_id, idempotency_key=idempotency_key, reason=reason)
        retracted_accs, _, _ = self._reduce_candidates(tank_id, 10_000, [candidate_from_mapping(r) for r in receipt.retracted_payload])
        delta = self._reducer.retract_accumulator_maps(tank_id, self._guild_accs[tank_id], retracted_accs)
        self._guild_accs[tank_id] = dict(delta.post_retraction_digest.accumulators)
        return {
            "tank_id": tank_id,
            "idempotency_key": idempotency_key,
            "retracted_revision_id": receipt.retracted_revision_id,
            "retracted_guilds": list(delta.retracted_guilds),
            "removed_empty_guilds": list(delta.removed_empty_guilds),
            "retracted_colony_count": delta.retracted_colony_count,
            "remaining_colonies": delta.post_retraction_digest.total_active_colonies,
            "post_retraction_digest": delta.post_retraction_digest.canonical_digest,
            "reason": reason,
        }

    def run_fault_replay(self, candidates: Sequence[ColonyCandidate] | None = None, cutoff_day: int = 60) -> dict[str, Any]:
        """Execute multi-mode parity plus stale-version, rollback-fence, and retraction fault replays."""
        dataset = (
            tuple(candidates)
            if candidates is not None
            else generate_synthetic_colonies(count=24, seed=9823, cutoff_day=cutoff_day, include_bleach_outlier=True)
        )
        parity = ReefParityProbe().verify_parity("fault-replay-parity", cutoff_day, dataset)
        sim = ReefBiotopePipeline(db_path=":memory:", feature_dim=self._feature_dim)
        try:
            half = max(1, len(dataset) // 2)
            first_half, second_half = dataset[:half], dataset[half:]
            c1 = sim.commit_batch("replay-tank", "k-1", 0, cutoff_day, first_half, microbatch_size=3)
            c2 = sim.commit_batch("replay-tank", "k-2", c1["revision_id"], cutoff_day, second_half, microbatch_size=3)
            c2_dup = sim.commit_batch("replay-tank", "k-2", c1["revision_id"], cutoff_day, second_half, microbatch_size=3)

            optimistic_rejected = False
            try:
                sim.commit_batch("replay-tank", "k-stale-rev", 0, cutoff_day, second_half)
            except OptimisticConflictError:
                optimistic_rejected = True

            stale_acc = sim._stepper.start_accumulator(sim._states["replay-tank"])
            rb = sim.rollback("replay-tank", target_revision=c1["revision_id"], reason="bleach_surge_replay")

            gate_rejected_stale = False
            try:
                dig = sim._reducer.finalize_digest("replay-tank", sim._guild_accs["replay-tank"])
                sim._gates["replay-tank"].evaluate_digest(dig, c1["revision_id"], rb["previous_fence_epoch"])
            except StaleRevisionError:
                gate_rejected_stale = True

            ranker_rejected_stale = False
            try:
                sim._stepper.apply_accumulated_step(sim._states["replay-tank"], stale_acc)
            except RevisionFenceError:
                ranker_rejected_stale = True

            # --- Incident hardening: voided old supplement replay + stale fence ---
            # Re-executing the same rollback-voided supplement key must not yield
            # a success receipt and must not book a second revision.
            voided_replay_rejected = False
            try:
                sim.commit_batch(
                    "replay-tank", "k-2", c1["revision_id"], cutoff_day, second_half, microbatch_size=3
                )
            except OptimisticConflictError:
                voided_replay_rejected = True
            replay_commit_count = sim.store._conn.execute(
                "SELECT COUNT(*) AS c FROM biotope_commits WHERE tank_id = 'replay-tank' AND idempotency_key = 'k-2';",
            ).fetchone()["c"]
            replay_active_rev = sim.store.get_active_snapshot("replay-tank").revision_id

            # A lagging write carrying the PRE-rollback fence token is rejected even
            # though its expected revision coincides with the restored checkpoint.
            stale_fence_rejected = False
            try:
                sim.commit_batch(
                    "replay-tank", "k-late-fence", c1["revision_id"], cutoff_day, second_half,
                    microbatch_size=3, expected_fence_epoch=rb["previous_fence_epoch"],
                )
            except OptimisticConflictError:
                stale_fence_rejected = True

            # Legitimate re-submission of the old supplement content under a NEW
            # key and the CURRENT fence restores the exact pre-rollback cumulative
            # digest (split/batch parity across rollback).
            resub = sim.commit_batch(
                "replay-tank", "k-resubmit-post-rb", c1["revision_id"], cutoff_day, second_half,
                microbatch_size=3, expected_fence_epoch=rb["new_fence_epoch"],
            )
            rollback_resubmit_digest_match = resub["guild_digest"] == c2["guild_digest"]
            rollback_resubmit_weights_match = list(resub["weights"]) == list(c2["weights"])

            # Hold reaping: the rev-2 quarantine holds belong to the invalidated
            # branch and are released; the rev-3 quarantine on the re-submitted
            # valid branch and the rollback audit hold on rev-1 must survive.
            invalidated_rev_set = set(rb["invalidated_revisions"])
            stale_hold_ids = [
                h.hold_id
                for h in sim.store.list_holds("replay-tank")
                if h.active and h.revision_id in invalidated_rev_set
            ]
            cleanup = sim.cleanup_invalid_holds("replay-tank")
            invalid_holds_released = bool(stale_hold_ids) and all(
                hid in cleanup["released_hold_ids"] for hid in stale_hold_ids
            )
            active_holds_after = sim.store.list_holds("replay-tank", active_only=True)
            valid_branch_isolation_preserved = (
                all(h.revision_id not in invalidated_rev_set for h in active_holds_after)
                and any(
                    h.guild_id == "bleach_hotspot" and h.revision_id == resub["revision_id"] and h.active
                    for h in active_holds_after
                )
                and any(h.severity == "rollback" and h.active for h in active_holds_after)
            )
            cleanup_idempotent = sim.cleanup_invalid_holds("replay-tank")["released_count"] == 0

            ret_a = sim.commit_batch("retract-tank", "rk-1", 0, cutoff_day, first_half, microbatch_size=2)
            sim.commit_batch("retract-tank", "rk-2", ret_a["revision_id"], cutoff_day, second_half, microbatch_size=2)
            retraction = sim.retract_batch("retract-tank", "rk-2", reason="late_quarantine_alert")
            exact_retraction_match = retraction["post_retraction_digest"] == ret_a["guild_digest"]

            checks = {
                "idempotent_dedupe_ok": bool(c2_dup["deduplicated"] and c2_dup["revision_id"] == c2["revision_id"]),
                "optimistic_conflict_rejected": optimistic_rejected,
                "rollback_fence_incremented": rb["new_fence_epoch"] > rb["previous_fence_epoch"],
                "drift_gate_rejected_stale_epoch": gate_rejected_stale,
                "rank_stepper_rejected_stale_accumulator": ranker_rejected_stale,
                "exact_late_retraction_matches_clean_state": exact_retraction_match,
                "voided_branch_replay_rejected": voided_replay_rejected,
                "voided_replay_not_rebooked": replay_commit_count == 1 and replay_active_rev == rb["restored_revision"],
                "stale_external_fence_rejected": stale_fence_rejected,
                "rollback_resubmit_matches_original_batch": rollback_resubmit_digest_match,
                "rollback_resubmit_weights_match": rollback_resubmit_weights_match,
                "invalid_holds_released": invalid_holds_released,
                "valid_branch_isolation_preserved": valid_branch_isolation_preserved,
                "hold_cleanup_idempotent": cleanup_idempotent,
            }
            return {
                "parity": {
                    "passed": parity.passed,
                    "all_digests_exact_match": parity.all_digests_exact_match,
                    "max_weight_drift": parity.max_weight_drift,
                    "baseline_digest": parity.baseline_digest,
                    "scenarios": [
                        {
                            "name": s.scenario_name,
                            "active_colonies": s.active_colonies,
                            "microbatch_count": s.microbatch_count,
                            "digest_match": s.digest_matches_baseline,
                            "max_weight_diff": s.max_weight_diff_from_baseline,
                            "quarantined_guilds": list(s.quarantined_guilds),
                        }
                        for s in parity.scenarios
                    ],
                },
                "fault_checks": checks,
                "all_checks_passed": bool(parity.passed and all(checks.values())),
            }
        finally:
            sim.close()

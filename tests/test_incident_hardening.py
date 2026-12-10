"""Incident-hardening regressions: rollback fence interception, voided-batch
replay receipts, idempotent no-double-booking, hold reaping with valid-branch
isolation, batch/whole parity, and extreme-scale resource bounds.
"""

from __future__ import annotations

import gc
import time
import tracemalloc
import unittest

from reef_tank_biotope.aquarium_wal_store import (
    AquariumWalStore,
    CommitVoidedError,
    HoldCleanupReport,
    OptimisticConflictError,
)
from reef_tank_biotope.http_api import ReefApiRouter
from reef_tank_biotope.pipeline import ReefBiotopePipeline
from reef_tank_biotope.reef_parity_probe import ReefParityProbe, generate_synthetic_colonies
from reef_tank_biotope.tank_spec_ingest import candidate_to_mapping


def _rows(candidates):
    return [candidate_to_mapping(c) for c in candidates]


class TestRollbackFenceInterception(unittest.TestCase):
    def setUp(self) -> None:
        self.pipeline = ReefBiotopePipeline(db_path=":memory:")
        self.colonies = generate_synthetic_colonies(
            count=24, seed=9823, cutoff_day=60, include_bleach_outlier=True
        )
        self.first, self.second = self.colonies[:12], self.colonies[12:]

    def tearDown(self) -> None:
        self.pipeline.close()

    def _rollback_after_two_batches(self):
        c1 = self.pipeline.commit_batch(
            "fence-tank", "base-k", 0, 60, self.first, microbatch_size=3
        )
        c2 = self.pipeline.commit_batch(
            "fence-tank", "old-supp-k", c1["revision_id"], 60, self.second, microbatch_size=3
        )
        rb = self.pipeline.rollback(
            "fence-tank", target_revision=c1["revision_id"], reason="bleach_surge"
        )
        return c1, c2, rb

    def test_stale_external_fence_token_is_rejected_after_rollback(self) -> None:
        c1, _c2, rb = self._rollback_after_two_batches()
        with self.assertRaises(OptimisticConflictError):
            self.pipeline.commit_batch(
                "fence-tank",
                "late-old-write",
                c1["revision_id"],
                60,
                self.second,
                microbatch_size=3,
                expected_fence_epoch=rb["previous_fence_epoch"],
            )
        # The alias keyword name must work too.
        with self.assertRaises(OptimisticConflictError):
            self.pipeline.commit_batch(
                "fence-tank",
                "late-old-write-2",
                c1["revision_id"],
                60,
                self.second,
                microbatch_size=3,
                fence_epoch=rb["previous_fence_epoch"],
            )
        active = self.pipeline.store.get_active_snapshot("fence-tank")
        self.assertEqual(active.revision_id, c1["revision_id"])
        self.assertEqual(active.fence_epoch, rb["new_fence_epoch"])
        keys = [
            r["idempotency_key"]
            for r in self.pipeline.store._conn.execute(
                "SELECT idempotency_key FROM biotope_commits WHERE tank_id='fence-tank' ORDER BY idempotency_key;"
            ).fetchall()
        ]
        self.assertNotIn("late-old-write", keys)
        self.assertNotIn("late-old-write-2", keys)

    def test_current_fence_resubmit_with_new_key_restores_original_batch(self) -> None:
        c1, c2, rb = self._rollback_after_two_batches()
        resub = self.pipeline.commit_batch(
            "fence-tank",
            "fresh-supp-k",
            c1["revision_id"],
            60,
            self.second,
            microbatch_size=3,
            expected_fence_epoch=rb["new_fence_epoch"],
        )
        self.assertEqual(resub["fence_epoch"], rb["new_fence_epoch"])
        # Exact rational cumulative digest and deterministic ranker weights match
        # the original two-commit pre-rollback state.
        self.assertEqual(resub["guild_digest"], c2["guild_digest"])
        self.assertEqual(list(resub["weights"]), list(c2["weights"]))

    def test_omitted_fence_token_keeps_legacy_revision_guard(self) -> None:
        c1, _c2, _rb = self._rollback_after_two_batches()
        # Legacy callers that omit the token still get the revision guard.
        with self.assertRaises(OptimisticConflictError):
            self.pipeline.commit_batch(
                "fence-tank", "legacy-stale-rev", 0, 60, self.second
            )
        # A fresh sequential commit with the correct revision (token omitted) works.
        ok = self.pipeline.commit_batch(
            "fence-tank", "legacy-current", c1["revision_id"], 60, self.second
        )
        self.assertEqual(ok["revision_id"], 3)


class TestVoidedBranchReplay(unittest.TestCase):
    def setUp(self) -> None:
        self.pipeline = ReefBiotopePipeline(db_path=":memory:")
        self.router = ReefApiRouter(self.pipeline)
        self.colonies = generate_synthetic_colonies(count=24, seed=9823, cutoff_day=60)
        self.first, self.second = self.colonies[:12], self.colonies[12:]

    def tearDown(self) -> None:
        self.pipeline.close()

    def test_replaying_rolled_back_key_raises_voided_conflict_and_never_rebooks(self) -> None:
        c1 = self.pipeline.commit_batch("void-tank", "k-base", 0, 60, self.first, microbatch_size=3)
        c2 = self.pipeline.commit_batch(
            "void-tank", "k-old-supp", c1["revision_id"], 60, self.second, microbatch_size=3
        )
        rb = self.pipeline.rollback("void-tank", target_revision=c1["revision_id"])
        self.assertIn("k-old-supp", rb["invalidated_commits"])

        with self.assertRaises(CommitVoidedError):
            self.pipeline.commit_batch(
                "void-tank", "k-old-supp", c1["revision_id"], 60, self.second, microbatch_size=3
            )
        # Even when the replay carries the stale pre-rollback fence token, the
        # canonical voided-key classification takes precedence over fence drift.
        with self.assertRaises(CommitVoidedError):
            self.pipeline.commit_batch(
                "void-tank",
                "k-old-supp",
                c1["revision_id"],
                60,
                self.second,
                microbatch_size=3,
                expected_fence_epoch=rb["previous_fence_epoch"],
            )
        # Repeated attempts keep failing the same way.
        for _ in range(2):
            with self.assertRaises(OptimisticConflictError):
                self.pipeline.commit_batch(
                    "void-tank", "k-old-supp", c1["revision_id"], 60, self.second, microbatch_size=3
                )

        row = self.pipeline.store._conn.execute(
            "SELECT status, COUNT(*) AS c FROM biotope_commits WHERE idempotency_key='k-old-supp' GROUP BY status;"
        ).fetchall()
        self.assertEqual([(r["status"], r["c"]) for r in row], [("rolled_back", 1)])
        active = self.pipeline.store.get_active_snapshot("void-tank")
        self.assertEqual(active.revision_id, c1["revision_id"])
        self.assertEqual(active.fence_epoch, rb["new_fence_epoch"])
        # The dead revision still exists as an audit checkpoint but is inactive.
        dead = self.pipeline.store._conn.execute(
            "SELECT is_active FROM aquarium_revisions WHERE tank_id='void-tank' AND revision_id=?;",
            (c2["revision_id"],),
        ).fetchone()
        self.assertEqual(int(dead["is_active"]), 0)

    def test_http_voided_replay_returns_409_not_success_receipt(self) -> None:
        c1 = self.pipeline.commit_batch("void-api", "ak-1", 0, 60, self.first)
        self.pipeline.commit_batch("void-api", "ak-old", c1["revision_id"], 60, self.second)
        self.pipeline.rollback("void-api", target_revision=c1["revision_id"])
        status, body = self.router.dispatch(
            "POST",
            "/api/v1/reef/commit",
            {
                "tank_id": "void-api",
                "idempotency_key": "ak-old",
                "expected_revision": c1["revision_id"],
                "cutoff_day": 60,
                "candidates": _rows(self.second),
            },
        )
        self.assertEqual(status, 409)
        self.assertEqual(body["error_type"], "CommitVoidedError")
        self.assertNotIn("revision_id", body)

    def test_http_stale_fence_fields_return_409(self) -> None:
        c1 = self.pipeline.commit_batch("fence-api", "fk-1", 0, 60, self.first)
        self.pipeline.commit_batch("fence-api", "fk-2", c1["revision_id"], 60, self.second)
        rb = self.pipeline.rollback("fence-api", target_revision=c1["revision_id"])
        for field in ("expected_fence_epoch", "fence_epoch"):
            status, body = self.router.dispatch(
                "POST",
                "/api/v1/reef/commit",
                {
                    "tank_id": "fence-api",
                    "idempotency_key": f"fk-stale-{field}",
                    "expected_revision": c1["revision_id"],
                    field: rb["previous_fence_epoch"],
                    "cutoff_day": 60,
                    "candidates": _rows(self.second),
                },
            )
            self.assertEqual(status, 409, msg=field)
            self.assertEqual(body["error_type"], "OptimisticConflictError", msg=field)
        # The current token through HTTP is accepted for a fresh key.
        status, body = self.router.dispatch(
            "POST",
            "/api/v1/reef/commit",
            {
                "tank_id": "fence-api",
                "idempotency_key": "fk-fresh",
                "expected_revision": c1["revision_id"],
                "expected_fence_epoch": rb["new_fence_epoch"],
                "cutoff_day": 60,
                "candidates": _rows(self.second),
            },
        )
        self.assertEqual(status, 200, body)
        self.assertTrue(body["deduplicated"] is False)

    def test_live_key_replay_still_deduplicates(self) -> None:
        c1 = self.pipeline.commit_batch("live-tank", "live-k", 0, 60, self.first)
        again = self.pipeline.commit_batch("live-tank", "live-k", 0, 60, self.first)
        self.assertTrue(again["deduplicated"])
        self.assertEqual(again["revision_id"], c1["revision_id"])

    def test_http_missing_expected_revision_is_bad_request(self) -> None:
        status, body = self.router.dispatch(
            "POST",
            "/api/v1/reef/commit",
            {"tank_id": "missing-rev", "idempotency_key": "k", "candidates": []},
        )
        self.assertEqual(status, 400)
        self.assertEqual(body["error_type"], "MissingVersionError")


class TestHoldCleanup(unittest.TestCase):
    def setUp(self) -> None:
        self.pipeline = ReefBiotopePipeline(db_path=":memory:")
        self.router = ReefApiRouter(self.pipeline)
        # Bleach outliers force quarantine holds on the second batch.
        self.colonies = generate_synthetic_colonies(
            count=30, seed=7, cutoff_day=60, include_bleach_outlier=True
        )

    def tearDown(self) -> None:
        self.pipeline.close()

    def test_cleanup_releases_invalid_branch_holds_but_keeps_valid_isolation(self) -> None:
        h1 = self.pipeline.commit_batch(
            "hold-tank", "hold-k1", 0, 60, self.colonies[:15], microbatch_size=2
        )
        h2 = self.pipeline.commit_batch(
            "hold-tank", "hold-k2", h1["revision_id"], 60, self.colonies[15:], microbatch_size=2
        )
        self.assertTrue(h2["quarantined_guilds"])
        rb = self.pipeline.rollback("hold-tank", target_revision=h1["revision_id"], reason="bleach")

        before = self.pipeline.store.list_holds("hold-tank")
        stale_ids = {h.hold_id for h in before if h.revision_id == h2["revision_id"] and h.active}
        valid_ids = {h.hold_id for h in before if h.revision_id == h1["revision_id"] and h.active}
        self.assertTrue(stale_ids)
        self.assertTrue(valid_ids)  # target-branch quarantine + rollback audit

        report = self.pipeline.cleanup_invalid_holds("hold-tank")
        self.assertIsInstance(report, dict)
        self.assertEqual(set(report["released_hold_ids"]), stale_ids)
        self.assertEqual(report["released_count"], len(stale_ids))

        all_rows = self.pipeline.store.list_holds("hold-tank")
        active = self.pipeline.store.list_holds("hold-tank", active_only=True)
        self.assertTrue(all(not h.active for h in all_rows if h.hold_id in stale_ids))
        active_ids = {h.hold_id for h in active}
        self.assertTrue(valid_ids.issubset(active_ids))
        # No active hold may still point at an invalidated revision.
        self.assertTrue(all(h.revision_id not in rb["invalidated_revisions"] for h in active))
        # The rollback audit hold on the restored branch is retained.
        self.assertTrue(any(h.severity == "rollback" and h.active for h in active))

        # Sweep is idempotent.
        second = self.pipeline.cleanup_invalid_holds("hold-tank")
        self.assertEqual(second["released_count"], 0)
        self.assertEqual(second["released_hold_ids"], [])

    def test_cleanup_preserves_new_branch_quarantine_after_resubmit(self) -> None:
        h1 = self.pipeline.commit_batch(
            "hold-resub", "hr-k1", 0, 60, self.colonies[:15], microbatch_size=2
        )
        h2 = self.pipeline.commit_batch(
            "hold-resub", "hr-k2", h1["revision_id"], 60, self.colonies[15:], microbatch_size=2
        )
        rb = self.pipeline.rollback("hold-resub", target_revision=h1["revision_id"])
        resub = self.pipeline.commit_batch(
            "hold-resub",
            "hr-k2-new",
            h1["revision_id"],
            60,
            self.colonies[15:],
            microbatch_size=2,
            expected_fence_epoch=rb["new_fence_epoch"],
        )
        self.assertIn("bleach_hotspot", resub["quarantined_guilds"])
        report = self.pipeline.store.release_invalid_holds("hold-resub")
        # Only the old rev-2 holds are swept; the rev-3 quarantine stays active.
        self.assertTrue(report.released_count >= 1)
        active = self.pipeline.store.list_holds("hold-resub", active_only=True)
        self.assertTrue(
            any(
                h.guild_id == "bleach_hotspot" and h.revision_id == resub["revision_id"]
                for h in active
            )
        )
        self.assertFalse(any(h.revision_id == h2["revision_id"] for h in active))

    def test_store_report_dataclass_and_alias_methods(self) -> None:
        store = AquariumWalStore(":memory:")
        try:
            store.ensure_tank_initialized("hold-alias", (0.25, 0.25, 0.25, 0.25))
            report = store.cleanup_invalid_holds("hold-alias")
            self.assertIsInstance(report, HoldCleanupReport)
            self.assertEqual(report.released_count, 0)
            self.assertEqual(report.released_hold_ids, ())
            # Aliases resolve to the same implementation and remain callable.
            self.assertIs(
                AquariumWalStore.purge_invalid_holds,
                AquariumWalStore.release_invalid_holds,
            )
            alias_report = store.purge_invalid_holds("hold-alias")
            self.assertEqual(alias_report.released_count, 0)
        finally:
            store.close()

    def test_http_cleanup_routes(self) -> None:
        h1 = self.pipeline.commit_batch(
            "hold-http", "hh-k1", 0, 60, self.colonies[:15], microbatch_size=2
        )
        self.pipeline.commit_batch(
            "hold-http", "hh-k2", h1["revision_id"], 60, self.colonies[15:], microbatch_size=2
        )
        self.pipeline.rollback("hold-http", target_revision=h1["revision_id"])
        for path in (
            "/api/v1/reef/holds/cleanup",
            "/api/v1/reef/holds/release",
        ):
            status, body = self.router.dispatch("POST", path, {"tank_id": "hold-http"})
            self.assertEqual(status, 200, (path, body))
            self.assertIn("released_count", body)
        # Second sweep via the route releases nothing.
        status, body = self.router.dispatch(
            "POST", "/api/v1/reef/holds/cleanup", {"tank_id": "hold-http"}
        )
        self.assertEqual(status, 200)
        self.assertEqual(body["released_count"], 0)
        # Empty body sweeps every tank and still succeeds.
        status, body = self.router.dispatch("POST", "/api/v1/reef/holds/cleanup", {})
        self.assertEqual(status, 200)
        self.assertIn("remaining_active_count", body)

    def test_routes_listing_includes_cleanup_endpoints(self) -> None:
        _status, body = self.router.dispatch("GET", "/routes")
        paths = {r["path"] for r in body["routes"]}
        self.assertIn("/api/v1/reef/holds/cleanup", paths)
        self.assertIn("/api/v1/reef/holds/release", paths)


class TestBatchWholeParity(unittest.TestCase):
    def test_microbatch_granularity_does_not_change_digest_or_weights(self) -> None:
        colonies = generate_synthetic_colonies(
            count=40, seed=555, cutoff_day=60, include_bleach_outlier=True
        )
        small = ReefBiotopePipeline(":memory:")
        large = ReefBiotopePipeline(":memory:")
        try:
            r1 = small.commit_batch("mb-parity", "mb-1", 0, 60, colonies, microbatch_size=1)
            r8 = large.commit_batch("mb-parity", "mb-8", 0, 60, colonies, microbatch_size=8)
            self.assertEqual(r1["guild_digest"], r8["guild_digest"])
            self.assertEqual(list(r1["weights"]), list(r8["weights"]))
        finally:
            small.close()
            large.close()

    def test_six_topology_probe_still_passes(self) -> None:
        report = ReefParityProbe(tolerance=1e-12).verify_parity(
            "incident-parity", 60, generate_synthetic_colonies(count=18, seed=4242)
        )
        self.assertTrue(report.passed)
        self.assertTrue(report.all_digests_exact_match)
        self.assertLessEqual(report.max_weight_drift, 1e-12)

    def test_fault_replay_all_incident_checks_pass(self) -> None:
        pipeline = ReefBiotopePipeline(":memory:")
        try:
            report = pipeline.run_fault_replay(cutoff_day=60)
            self.assertTrue(report["all_checks_passed"], report["fault_checks"])
            for key in (
                "voided_branch_replay_rejected",
                "voided_replay_not_rebooked",
                "stale_external_fence_rejected",
                "rollback_resubmit_matches_original_batch",
                "invalid_holds_released",
                "valid_branch_isolation_preserved",
                "hold_cleanup_idempotent",
            ):
                self.assertTrue(report["fault_checks"][key], key)
        finally:
            pipeline.close()


class TestExtremeScaleBounds(unittest.TestCase):
    def test_large_pipeline_run_time_and_peak_memory_bounded(self) -> None:
        item_count = 6000
        batch_count = 6
        per_batch = item_count // batch_count
        pipeline = ReefBiotopePipeline(":memory:")
        gc.collect()
        was_tracing = tracemalloc.is_tracing()
        if not was_tracing:
            tracemalloc.start()
        else:
            tracemalloc.reset_peak()
        started = time.perf_counter()
        try:
            for b in range(batch_count):
                chunk = generate_synthetic_colonies(
                    count=per_batch, seed=700 + b, cutoff_day=60,
                    include_bleach_outlier=(b == batch_count - 1),
                )
                pipeline.commit_batch(
                    "scale-bounds",
                    f"scale-k-{b:03d}",
                    b,
                    60,
                    chunk,
                    microbatch_size=max(1, per_batch // 8),
                )
        finally:
            elapsed = time.perf_counter() - started
            _current, peak_bytes = tracemalloc.get_traced_memory()
            if not was_tracing:
                tracemalloc.stop()
            pipeline.close()

        # Generous outer bounds for shared CI/sandbox hosts; the design target is
        # linear O(N) time and O(batch) working memory with a small constant.
        self.assertLess(elapsed, 60.0, f"scale run too slow: {elapsed:.1f}s")
        self.assertLess(peak_bytes, 256 * 1024 * 1024, f"peak memory too high: {peak_bytes}")
        self.assertLess(peak_bytes / item_count, 20_000, "per-item Python peak memory too high")

    def test_memory_scaling_remains_linear_at_extended_sizes(self) -> None:
        report = ReefParityProbe().probe_linear_memory(
            sizes=(120, 480, 960), max_overhead_factor=3.0
        )
        self.assertTrue(report.within_linear_bound, report)
        self.assertLessEqual(report.linearity_overhead_factor, 3.0)
        for point in report.points:
            self.assertGreater(point.peak_bytes, 0)
            self.assertGreater(point.elapsed_ms, 0.0)


if __name__ == "__main__":
    unittest.main()

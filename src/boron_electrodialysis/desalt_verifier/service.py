"""Schedule parity verification, fault replay, and tracemalloc memory probing."""

from __future__ import annotations

import gc
import random
import tracemalloc
from typing import Sequence

from boron_electrodialysis.brine_cell_ingest import (
    BrineCellIngestService,
    BrineCellReading,
    IngestWindowPolicy,
)
from boron_electrodialysis.fouling_quarantine import (
    FoulingQuarantineService,
    StaleRevisionError,
)
from boron_electrodialysis.ion_flux_align import IonFluxAlignService
from boron_electrodialysis.membrane_wal_store import (
    EpochConflictError,
    MembraneWalStoreService,
    RevisionConflictError,
    StoreError,
)
from boron_electrodialysis.stack_shard_merge import StackShardMergeService
from boron_electrodialysis.voltage_accum import VoltageAccumService

from .contracts import (
    FaultReplayReport,
    LinearMemoryProbeReport,
    ParitySuiteReport,
    ScheduleOutcome,
)


def generate_synthetic_readings(
    count: int,
    base_ts_ms: int = 1_733_700_000_000,
    stack_count: int = 4,
    seed: int = 9804,
) -> tuple[BrineCellReading, ...]:
    """Generate deterministic high-salinity brine membrane-pair telemetry."""
    rng = random.Random(seed)
    items: list[BrineCellReading] = []
    for idx in range(count):
        stack_idx = (idx % max(1, stack_count)) + 1
        feed = 180.0 + rng.uniform(-3.0, 4.5)
        desalt = 0.72 + rng.uniform(-0.04, 0.05)
        lim_cur = 345.0 + rng.uniform(-8.0, 12.0)
        items.append(
            BrineCellReading(
                cell_id=f"CELL-SYN-{idx:04d}",
                stack_id=f"STACK-SYN-{stack_idx:02d}",
                sample_ts_ms=base_ts_ms + (idx * 1000),
                boron_mg_l=410.0 + rng.uniform(-6.0, 8.0),
                feed_salinity_g_l=feed,
                diluate_salinity_g_l=feed * (1.0 - desalt),
                limiting_current_a_m2=lim_cur,
                applied_current_a_m2=lim_cur * rng.uniform(0.78, 0.90),
                stack_voltage_v=28.0 + rng.uniform(-0.6, 0.9),
                conductivity_ms_cm=164.0 + rng.uniform(-2.5, 3.0),
                membrane_resistance_ohm_cm2=4.2 + rng.uniform(-0.15, 0.20),
            )
        )
    return tuple(items)


class DesaltVerifierService:
    """Runs invariance suites, fault replays, and linear-memory probes."""

    def __init__(self, seed: int = 9804) -> None:
        self._seed = seed

    def _run_chunked_schedule(
        self,
        schedule_name: str,
        readings: Sequence[BrineCellReading],
        policy: IngestWindowPolicy,
        chunk_size: int | None,
        by_stack: bool = False,
        polarity_reversed: bool = False,
    ) -> ScheduleOutcome:
        ingest = BrineCellIngestService()
        merger = StackShardMergeService()
        accum = VoltageAccumService()
        active = ingest.ingest_window(readings, policy).accepted

        if by_stack:
            grouped = ingest.partition_by_stack(active)
            chunks = [grouped[sid] for sid in reversed(sorted(grouped.keys()))]
        elif chunk_size is None or chunk_size <= 0 or chunk_size >= len(active):
            chunks = [active] if active else []
        else:
            chunks = [active[i : i + chunk_size] for i in range(0, len(active), chunk_size)]

        shards = [merger.build_shard_from_readings(chunk) for chunk in chunks]
        report = merger.finalize_report(merger.merge_accumulators(shards))
        step = accum.step_from_shards(shards, membrane_revision=1, polarity_reversed=polarity_reversed)
        return ScheduleOutcome(
            schedule_name=schedule_name,
            cell_count=report.cell_count,
            mean_desalination_rate=report.mean_desalination_rate,
            weighted_desalination_rate=report.weighted_desalination_rate,
            desalination_variance=report.desalination_variance,
            exact_signature=report.exact_signature,
            weights=step.updated_weights,
        )

    def _inject_noise_rows(
        self,
        readings: Sequence[BrineCellReading],
        policy: IngestWindowPolicy,
    ) -> list[BrineCellReading]:
        ts_mid = (policy.window_start_ms + policy.window_cutoff_ms) // 2
        pad = BrineCellReading("CELL-PAD-999", "STACK-NOISE", ts_mid, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, False, False, True)
        wash = BrineCellReading("CELL-WASH-999", "STACK-NOISE", ts_mid + 1, 5.0, 8.0, 7.8, 15.0, 0.0, 0.4, 9.0, 11.0, True, True, False)
        future = BrineCellReading("CELL-FUTURE-999", "STACK-NOISE", policy.window_cutoff_ms + 50_000, 999.0, 300.0, 10.0, 500.0, 450.0, 40.0, 220.0, 3.5)
        return [*readings, pad, wash, future]

    def run_parity_suite(
        self,
        readings: Sequence[BrineCellReading],
        policy: IngestWindowPolicy,
        polarity_reversed: bool = False,
    ) -> ParitySuiteReport:
        """Compare single, micro, full, shuffled, reversed, sharded, and padded schedules."""
        shuffled = list(readings)
        random.Random(self._seed).shuffle(shuffled)
        noisy = self._inject_noise_rows(shuffled, policy)
        schedules = (
            ("full", readings, None, False),
            ("single", readings, 1, False),
            ("micro_2", readings, 2, False),
            ("micro_3", readings, 3, False),
            ("shuffled", shuffled, 2, False),
            ("reversed", list(reversed(readings)), 3, False),
            ("sharded_by_stack", shuffled, None, True),
            ("padded_and_future", noisy, 2, False),
        )
        outcomes = tuple(
            self._run_chunked_schedule(name, rows, policy, csize, by_stack, polarity_reversed)
            for name, rows, csize, by_stack in schedules
        )
        base = outcomes[0]
        mismatches = tuple(
            c.schedule_name
            for c in outcomes[1:]
            if (c.exact_signature, c.mean_desalination_rate, c.weighted_desalination_rate, c.desalination_variance, c.weights)
            != (base.exact_signature, base.mean_desalination_rate, base.weighted_desalination_rate, base.desalination_variance, base.weights)
        )
        return ParitySuiteReport(len(mismatches) == 0, base.schedule_name, mismatches, outcomes)

    def probe_linear_memory(self, small_n: int = 120, large_n: int = 600) -> LinearMemoryProbeReport:
        """Measure peak tracemalloc allocation at two scales to verify O(N) bounds."""
        if small_n <= 0 or large_n <= small_n:
            raise ValueError("require 0 < small_n < large_n")

        def _measure_peak(n: int) -> int:
            gc.collect()
            was_tracing = tracemalloc.is_tracing()
            if not was_tracing:
                tracemalloc.start()
            tracemalloc.reset_peak()
            base_ts = 1_733_700_000_000
            policy = IngestWindowPolicy(base_ts, base_ts + (n * 1000) + 1000)
            rows = generate_synthetic_readings(n, base_ts_ms=base_ts, seed=self._seed)
            summary = BrineCellIngestService().ingest_window(rows, policy)
            aligned = IonFluxAlignService().align_cells(summary.accepted)
            merger = StackShardMergeService()
            _ = merger.finalize_report(merger.build_shard_from_aligned(aligned.cells))
            _, peak = tracemalloc.get_traced_memory()
            if not was_tracing:
                tracemalloc.stop()
            return int(peak)

        small_peak = max(1, _measure_peak(small_n))
        large_peak = max(1, _measure_peak(large_n))
        size_ratio = float(large_n) / float(small_n)
        memory_ratio = float(large_peak) / float(small_peak)
        bytes_per_cell = float(large_peak) / float(large_n)
        is_bounded = (memory_ratio <= size_ratio * 2.2) and (bytes_per_cell <= 16_384.0)
        return LinearMemoryProbeReport(small_n, large_n, small_peak, large_peak, size_ratio, memory_ratio, bytes_per_cell, is_bounded)

    def run_fault_replay_suite(self) -> FaultReplayReport:
        """Exercise schedule parity, stale fencing, idempotency, retraction, and rollback."""
        base_ts = 1_733_700_000_000
        policy = IngestWindowPolicy(base_ts, base_ts + 100_000)
        rows = generate_synthetic_readings(12, base_ts_ms=base_ts, seed=self._seed)
        parity = self.run_parity_suite(rows, policy)

        store = MembraneWalStoreService(":memory:")
        merger, quarantine, accum = StackShardMergeService(), FoulingQuarantineService(), VoltageAccumService()
        try:
            shard_a = merger.build_shard_from_readings(rows[:6])
            shard_b = merger.build_shard_from_readings(rows[6:])
            eval_1 = quarantine.evaluate_readings(rows[:6], membrane_revision=1)
            rep_1 = merger.commit_shard(shard_a, revision=1)
            accum.step_from_shards((shard_a,), membrane_revision=1)
            receipt_1 = store.commit_batch("fault-replay-key-a", 0, 1, shard_a, rep_1, accum.snapshot_state(), eval_1.decisions)
            replay = store.commit_batch("fault-replay-key-a", 0, 1, shard_a, rep_1, accum.snapshot_state(), eval_1.decisions)
            idempotent_ok = replay.idempotent_replay and replay.revision == receipt_1.revision

            stale_blocked = False
            try:
                quarantine.evaluate_readings(rows[:6], membrane_revision=0)
            except StaleRevisionError:
                stale_blocked = True

            conflict_blocked = False
            try:
                store.commit_batch("fault-replay-conflict", 0, 2, shard_b, rep_1, accum.snapshot_state(), ())
            except RevisionConflictError:
                conflict_blocked = True

            eval_2 = quarantine.evaluate_readings(rows[6:], membrane_revision=2)
            rep_2 = merger.commit_shard(shard_b, revision=2)
            accum.step_from_shards((shard_b,), membrane_revision=2)
            store.commit_batch("fault-replay-key-b", 1, 2, shard_b, rep_2, accum.snapshot_state(), eval_2.decisions)

            retracted_shard = store.load_committed_shard("fault-replay-key-b")
            rep_retract = merger.apply_retraction(retracted_shard, new_revision=3)
            store.retract_commit("fault-replay-key-b", "fault_replay_late_retraction", rep_retract, accum.snapshot_state())
            retraction_exact = rep_retract.exact_signature == rep_1.exact_signature

            rb = store.rollback_to_revision(1)
            rb_merge = merger.rollback_to_revision(1)
            quarantine.rollback_to_revision(1)
            rb_accum = accum.rollback_to_revision(1)
            rollback_ok = (
                rb.target_revision == 1
                and rb_merge.exact_signature == rep_1.exact_signature
                and rb_accum.weights == receipt_1.weights
                and quarantine.active_revision == 1
            )
        finally:
            store.close()

        return FaultReplayReport(
            parity_passed=parity.all_match,
            stale_revision_blocked=stale_blocked and conflict_blocked,
            idempotent_replay_verified=idempotent_ok,
            retraction_exact_parity=retraction_exact,
            rollback_isolation_verified=rollback_ok,
            details={"schedules_verified": len(parity.outcomes), "retraction_signature_match": retraction_exact, "rollback_target_revision": 1},
        )

    def run_branch_fence_replay(self) -> dict[str, object]:
        """Replay the rollback-across-retraction incident and late old-write penetration.

        Verifies, through the full pipeline/HTTP-facing API:
        1. A rollback crossing a retraction point reconciles batch statuses,
           fouling holds, exact report signature, and ledger weights to the target
           revision, and the restored normal batch can be retracted again.
        2. Late writes bound to the superseded generation (stale revision token,
           stale epoch token, same-key retry of a rolled-back batch, late
           retraction) are all rejected with conflicts and cannot advance state.
        3. A current-generation write continues on the monotonic high revision
           sequence without number reuse.
        """
        # Lazy import: pipeline imports this verifier package at module load.
        from boron_electrodialysis.pipeline import ElectrodialysisPipeline

        base_ts = 1_733_700_000_000
        cutoff = base_ts + 60_000

        def _dicts(seed: int, n: int = 6) -> list[dict[str, object]]:
            return [r.to_dict() for r in generate_synthetic_readings(n, base_ts_ms=base_ts, seed=seed)]

        foul_rows: list[dict[str, object]] = [
            {
                "cell_id": "CELL-FENCE-FOUL-1", "stack_id": "STACK-FENCE-FOUL",
                "sample_ts_ms": base_ts + 1_000, "boron_mg_l": 430.0,
                "feed_salinity_g_l": 190.0, "diluate_salinity_g_l": 50.0,
                "limiting_current_a_m2": 350.0, "applied_current_a_m2": 290.0,
                "stack_voltage_v": 29.0, "conductivity_ms_cm": 52.0,
                "membrane_resistance_ohm_cm2": 28.5,
            },
            {
                "cell_id": "CELL-FENCE-FOUL-2", "stack_id": "STACK-FENCE-FOUL",
                "sample_ts_ms": base_ts + 2_000, "boron_mg_l": 432.0,
                "feed_salinity_g_l": 191.0, "diluate_salinity_g_l": 51.0,
                "limiting_current_a_m2": 351.0, "applied_current_a_m2": 291.0,
                "stack_voltage_v": 29.2, "conductivity_ms_cm": 48.0,
                "membrane_resistance_ohm_cm2": 30.0,
            },
        ]

        def _m_only_signature(records: list[dict[str, object]]) -> tuple[int, str, ...]:
            policy = IngestWindowPolicy(base_ts, cutoff)
            summary = BrineCellIngestService().ingest_mappings(records, policy)
            aligned = IonFluxAlignService().align_cells(summary.accepted)
            merger = StackShardMergeService()
            return merger.finalize_report(
                merger.build_shard_from_aligned(aligned.cells)
            ).exact_signature

        checks: dict[str, bool] = {}
        details: dict[str, object] = {}
        pipeline = ElectrodialysisPipeline(":memory:")
        try:
            n_payload = _dicts(101) + foul_rows
            m_payload = _dicts(202)
            p_payload = _dicts(303)
            x_payload = _dicts(404)
            q_payload = _dicts(505)

            r_n = pipeline.commit_stack_batch(
                "fence-normal-N", n_payload, base_ts, cutoff, expected_revision=0
            )
            checks["normal_batch_quarantines_foul_stack"] = (
                r_n["receipt"]["revision"] == 1
                and "STACK-FENCE-FOUL" in r_n["receipt"]["quarantined_stacks"]
            )

            r_m = pipeline.commit_stack_batch(
                "fence-batch-M", m_payload, base_ts, cutoff, expected_revision=1
            )
            target_signature = r_m["report"]["exact_signature"]
            target_weights = r_m["voltage_step"]["updated_weights"]
            checks["target_revision_is_2"] = r_m["receipt"]["revision"] == 2

            pipeline.retract_stack_batch("fence-normal-N", "fence_late_retraction")
            r_p = pipeline.commit_stack_batch(
                "fence-old-P", p_payload, base_ts, cutoff, expected_revision=3
            )
            checks["old_branch_head_is_4"] = r_p["receipt"]["revision"] == 4

            rb = pipeline.rollback_revision(2)
            rb_meta = rb["rollback"]
            ledger = pipeline.get_revisions_state()["ledger"]
            db_holds = sorted(str(h["stack_id"]) for h in ledger["active_holds"])
            mem_holds = sorted(pipeline.quarantine.get_active_holds().keys())
            n_receipt = pipeline.store.find_committed_batch("fence-normal-N")

            checks["rollback_opens_new_epoch"] = rb_meta["epoch"] == 2
            checks["crossed_retraction_commit_restored"] = rb_meta["restored_commits"] >= 1
            checks["crossed_retraction_holds_reactivated"] = rb_meta["restored_holds"] >= 1
            checks["ledger_active_revision_restored"] = ledger["active_revision"] == 2
            checks["ledger_active_commit_count_matches_report"] = (
                ledger["total_active_commits"] == 2
            )
            checks["report_signature_matches_target_ledger"] = (
                pipeline.get_revisions_state()["report"]["exact_signature"] == target_signature
            )
            checks["weights_match_target_ledger"] = (
                pipeline.get_revisions_state()["weights"]["weights"] == list(target_weights)
            )
            checks["batch_hold_ledger_memory_rollback_aligned"] = (
                db_holds == mem_holds == rb["active_holds"] == ["STACK-FENCE-FOUL"]
            )
            checks["restored_normal_batch_is_committed"] = (
                n_receipt is not None and n_receipt.revision == 1
            )

            # The restored normal batch must be retractable again, with exact parity.
            rr_again = pipeline.retract_stack_batch(
                "fence-normal-N", "retry_after_cross_rollback"
            )
            checks["restored_batch_reretraction_exact"] = (
                list(rr_again["report"]["exact_signature"]) == list(_m_only_signature(m_payload))
            )
            state_after = pipeline.get_revisions_state()
            checks["after_reretract_ledger_count_and_holds_consistent"] = (
                state_after["ledger"]["total_active_commits"] == 1
                and sorted(str(h["stack_id"]) for h in state_after["ledger"]["active_holds"]) == []
                and sorted(pipeline.quarantine.get_active_holds().keys()) == []
                and rr_again["retraction"]["deactivated_hold_stacks"] == ["STACK-FENCE-FOUL"]
            )

            active_rev = pipeline.store.get_active_revision()
            active_epoch = pipeline.store.get_epoch()

            def _expect_conflict(name: str, fn: object, exc_type: type[Exception]) -> None:
                try:
                    fn()  # type: ignore[operator]
                    checks[name] = False
                except exc_type:
                    checks[name] = True
                except Exception as exc:  # noqa: BLE001 - diagnostic for the report
                    checks[name] = False
                    details[name + "_unexpected"] = f"{type(exc).__name__}: {exc}"

            _expect_conflict(
                "late_stale_revision_blocked",
                lambda: pipeline.commit_stack_batch(
                    "fence-late-stale", x_payload, base_ts, cutoff, expected_revision=3
                ),
                RevisionConflictError,
            )
            _expect_conflict(
                "sealed_key_same_key_retry_blocked",
                lambda: pipeline.commit_stack_batch("fence-old-P", p_payload, base_ts, cutoff),
                RevisionConflictError,
            )
            _expect_conflict(
                "stale_epoch_token_blocked",
                lambda: pipeline.commit_stack_batch(
                    "fence-late-epoch", x_payload, base_ts, cutoff,
                    expected_revision=active_rev, expected_epoch=1,
                ),
                EpochConflictError,
            )
            _expect_conflict(
                "late_retraction_of_rolled_back_batch_blocked",
                lambda: pipeline.retract_stack_batch("fence-old-P"),
                StoreError,
            )
            checks["blocked_writes_do_not_advance_state"] = (
                pipeline.store.get_active_revision() == active_rev
                and pipeline.store.get_epoch() == active_epoch
            )

            r_q = pipeline.commit_stack_batch(
                "fence-new-Q", q_payload, base_ts, cutoff,
                expected_revision=active_rev, expected_epoch=active_epoch,
            )
            checks["current_generation_commit_uses_monotonic_high_revision"] = (
                r_q["receipt"]["revision"] == active_rev + 1
                and r_q["receipt"]["epoch"] == active_epoch
            )

            # A second cross-retraction rollback must reconcile identically (cycle safe).
            rb2 = pipeline.rollback_revision(2)
            state3 = pipeline.get_revisions_state()
            checks["repeated_cross_rollback_stays_consistent"] = (
                rb2["rollback"]["restored_commits"] >= 1
                and rb2["rollback"]["epoch"] == active_epoch + 1
                and state3["ledger"]["total_active_commits"] == 2
                and state3["report"]["exact_signature"] == target_signature
                and pipeline.store.find_committed_batch("fence-normal-N") is not None
            )
        finally:
            pipeline.close()

        all_passed = all(checks.values())
        details["checks"] = checks
        details["passed"] = sum(1 for ok in checks.values() if ok)
        details["total"] = len(checks)
        return {"all_passed": all_passed, "checks": checks, "details": details}

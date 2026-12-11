"""Regression tests for the rollback-across-retraction incident and late-old-write fence.

Covers the production narrative:

* A rollback crossing a retraction point must reconcile batch status, fouling
  holds, exact report signature, and ledger weights to the target revision,
  and the originally normal batch must become retractable again.
* Backlogged old-generation writes (stale revision/epoch tokens, same-key
  retry of a rollback-sealed batch, late retraction) are reliably rejected.
* The system's adjudication — globally monotonic, never-reused revision
  numbers plus a monotonic branch ``epoch`` fence — keeps the new branch
  contiguous in fencing terms without letting old writes alias it.
* The fixes stay O(1) on the commit hot path and keep throughput/memory
  bounds under many commits and extreme fouling.
"""

from __future__ import annotations

import json
import tempfile
import time
import unittest
from pathlib import Path

from boron_electrodialysis.cli import run_bench_command
from boron_electrodialysis.desalt_verifier import DesaltVerifierService, generate_synthetic_readings
from boron_electrodialysis.http_api import ElectrodialysisRouter
from boron_electrodialysis.membrane_wal_store import (
    EpochConflictError,
    MembraneWalStoreService,
    RevisionConflictError,
    StoreError,
)
from boron_electrodialysis.pipeline import ElectrodialysisPipeline

BASE_TS = 1_733_700_000_000
CUTOFF_TS = BASE_TS + 60_000


def _synthetic_records(seed: int, count: int = 6, base_ts: int = BASE_TS) -> list[dict[str, object]]:
    return [
        row.to_dict()
        for row in generate_synthetic_readings(count, base_ts_ms=base_ts, seed=seed)
    ]


def _fouled_records(base_ts: int = BASE_TS) -> list[dict[str, object]]:
    """Two extreme-fouling cells on STACK-REG-FOUL (hard quarantine thresholds)."""
    return [
        {
            "cell_id": "CELL-REG-FOUL-1",
            "stack_id": "STACK-REG-FOUL",
            "sample_ts_ms": base_ts + 1_000,
            "boron_mg_l": 430.0,
            "feed_salinity_g_l": 190.0,
            "diluate_salinity_g_l": 50.0,
            "limiting_current_a_m2": 350.0,
            "applied_current_a_m2": 290.0,
            "stack_voltage_v": 29.0,
            "conductivity_ms_cm": 52.0,
            "membrane_resistance_ohm_cm2": 28.5,
        },
        {
            "cell_id": "CELL-REG-FOUL-2",
            "stack_id": "STACK-REG-FOUL",
            "sample_ts_ms": base_ts + 2_000,
            "boron_mg_l": 432.0,
            "feed_salinity_g_l": 191.0,
            "diluate_salinity_g_l": 51.0,
            "limiting_current_a_m2": 351.0,
            "applied_current_a_m2": 291.0,
            "stack_voltage_v": 29.2,
            "conductivity_ms_cm": 48.0,
            "membrane_resistance_ohm_cm2": 30.0,
        },
    ]


class CrossRetractionRollbackConsistencyTest(unittest.TestCase):
    """Batch status, quarantine holds, and ledger weights must agree after the rollback."""

    def setUp(self) -> None:
        self.pipeline = ElectrodialysisPipeline(":memory:")
        self.n_payload = _synthetic_records(101) + _fouled_records()
        self.m_payload = _synthetic_records(202)
        self.p_payload = _synthetic_records(303)

    def tearDown(self) -> None:
        self.pipeline.close()

    def _build_timeline(self) -> dict[str, object]:
        r_n = self.pipeline.commit_stack_batch(
            "reg-normal-N", self.n_payload, BASE_TS, CUTOFF_TS, expected_revision=0
        )
        self.assertIn("STACK-REG-FOUL", r_n["receipt"]["quarantined_stacks"])
        r_m = self.pipeline.commit_stack_batch(
            "reg-batch-M", self.m_payload, BASE_TS, CUTOFF_TS, expected_revision=1
        )
        self.assertEqual(r_m["receipt"]["revision"], 2)
        self.pipeline.retract_stack_batch("reg-normal-N", "late_sensor_fault")
        r_p = self.pipeline.commit_stack_batch(
            "reg-old-P", self.p_payload, BASE_TS, CUTOFF_TS, expected_revision=3
        )
        self.assertEqual(r_p["receipt"]["revision"], 4)
        return {
            "target_signature": r_m["report"]["exact_signature"],
            "target_weights": r_m["voltage_step"]["updated_weights"],
        }

    def test_rollback_across_retraction_reconciles_all_ledgers(self) -> None:
        target = self._build_timeline()

        rb = self.pipeline.rollback_revision(2)
        meta = rb["rollback"]
        self.assertEqual(meta["target_revision"], 2)
        self.assertEqual(meta["epoch"], 2)
        self.assertGreaterEqual(meta["restored_commits"], 1)
        self.assertGreaterEqual(meta["restored_holds"], 1)

        state = self.pipeline.get_revisions_state()
        ledger = state["ledger"]
        self.assertEqual(ledger["active_revision"], 2)
        self.assertEqual(ledger["epoch"], 2)
        # N (restored) + M are the effective committed batches at revision 2.
        self.assertEqual(ledger["total_active_commits"], 2)
        self.assertEqual(
            state["report"]["exact_signature"], target["target_signature"]
        )
        self.assertEqual(
            list(state["weights"]["weights"]), list(target["target_weights"])
        )

        db_holds = sorted(str(h["stack_id"]) for h in ledger["active_holds"])
        mem_holds = sorted(self.pipeline.quarantine.get_active_holds().keys())
        self.assertEqual(db_holds, ["STACK-REG-FOUL"])
        self.assertEqual(mem_holds, ["STACK-REG-FOUL"])
        self.assertEqual(rb["active_holds"], ["STACK-REG-FOUL"])

        restored = self.pipeline.store.find_committed_batch("reg-normal-N")
        self.assertIsNotNone(restored)
        self.assertEqual(restored.revision, 1)
        row = self.pipeline.store._conn.execute(
            "SELECT status FROM stack_commits WHERE batch_key = 'reg-normal-N'"
        ).fetchone()
        self.assertEqual(row[0], "committed")

    def test_restored_normal_batch_can_be_retracted_again_with_exact_parity(self) -> None:
        self._build_timeline()
        self.pipeline.rollback_revision(2)

        # The symptom in the incident: this used to raise StoreError/409.
        again = self.pipeline.retract_stack_batch(
            "reg-normal-N", "retry_after_cross_rollback"
        )
        self.assertEqual(again["retraction"]["original_revision"], 1)
        self.assertEqual(
            again["retraction"]["deactivated_hold_stacks"], ["STACK-REG-FOUL"]
        )

        # Subtracting N from the restored N+M state leaves exactly M's signature.
        from boron_electrodialysis.brine_cell_ingest import (
            BrineCellIngestService,
            IngestWindowPolicy,
        )
        from boron_electrodialysis.ion_flux_align import IonFluxAlignService
        from boron_electrodialysis.stack_shard_merge import StackShardMergeService

        summary = BrineCellIngestService().ingest_mappings(
            self.m_payload, IngestWindowPolicy(BASE_TS, CUTOFF_TS)
        )
        aligned = IonFluxAlignService().align_cells(summary.accepted)
        merger = StackShardMergeService()
        m_signature = merger.finalize_report(
            merger.build_shard_from_aligned(aligned.cells)
        ).exact_signature
        self.assertEqual(list(again["report"]["exact_signature"]), list(m_signature))

        state = self.pipeline.get_revisions_state()
        self.assertEqual(state["ledger"]["total_active_commits"], 1)
        self.assertEqual(state["ledger"]["active_holds"], [])
        self.assertEqual(self.pipeline.quarantine.get_active_holds(), {})

    def test_repeated_cross_retraction_rollback_is_idempotent(self) -> None:
        self._build_timeline()
        self.pipeline.rollback_revision(2)
        self.pipeline.retract_stack_batch("reg-normal-N")
        rb2 = self.pipeline.rollback_revision(2)
        self.assertGreaterEqual(rb2["rollback"]["restored_commits"], 1)
        state = self.pipeline.get_revisions_state()
        self.assertEqual(state["ledger"]["total_active_commits"], 2)
        self.assertIsNotNone(self.pipeline.store.find_committed_batch("reg-normal-N"))
        # Epoch keeps advancing as a monotonic fence.
        self.assertEqual(rb2["rollback"]["epoch"], 3)
        self.assertEqual(self.pipeline.store.get_epoch(), 3)


class LateOldWriteFenceTest(unittest.TestCase):
    """Backlogged old-generation data must be blocked after a rollback."""

    def setUp(self) -> None:
        self.pipeline = ElectrodialysisPipeline(":memory:")
        self.router = ElectrodialysisRouter(self.pipeline)
        self.p_payload = _synthetic_records(303)
        self.x_payload = _synthetic_records(404)

    def tearDown(self) -> None:
        self.pipeline.close()

    def _rollback_after_old_branch(self) -> int:
        self.pipeline.commit_stack_batch(
            "fence-P", self.p_payload, BASE_TS, CUTOFF_TS, expected_revision=0
        )
        rb = self.pipeline.rollback_revision(0)
        self.assertEqual(rb["rollback"]["epoch"], 2)
        return rb["rollback"]["epoch"]

    def test_sealed_batch_key_retry_is_rejected_even_without_tokens(self) -> None:
        self._rollback_after_old_branch()
        # The exact penetration vector: same key, no expected_revision/epoch.
        with self.assertRaises(RevisionConflictError):
            self.pipeline.commit_stack_batch(
                "fence-P", self.p_payload, BASE_TS, CUTOFF_TS
            )
        self.assertEqual(self.pipeline.store.get_active_revision(), 0)

    def test_stale_revision_and_epoch_tokens_are_rejected(self) -> None:
        epoch = self._rollback_after_old_branch()
        # The old branch tip was revision 1; after rollback the active tip is 0.
        with self.assertRaises(RevisionConflictError):
            self.pipeline.commit_stack_batch(
                "fence-late-rev", self.x_payload, BASE_TS, CUTOFF_TS,
                expected_revision=1,
            )
        with self.assertRaises(EpochConflictError):
            self.pipeline.commit_stack_batch(
                "fence-late-epoch", self.x_payload, BASE_TS, CUTOFF_TS,
                expected_revision=0, expected_epoch=epoch - 1,
            )
        with self.assertRaises(StoreError):
            self.pipeline.retract_stack_batch("fence-P")

    def test_http_returns_409_for_all_penetration_vectors(self) -> None:
        self._rollback_after_old_branch()
        body = json.dumps(
            {
                "batch_key": "fence-http-late",
                "window_start_ms": BASE_TS,
                "window_cutoff_ms": BASE_TS + 20_000,
                "records": [r.to_dict() for r in generate_synthetic_readings(6, seed=404, base_ts_ms=BASE_TS)],
                "expected_revision": 1,
            }
        ).encode()
        code, payload = self.router.dispatch("POST", "/api/v1/stacks/commit", body)
        self.assertEqual(code, 409)
        self.assertIn("error", payload)

        retry_body = json.dumps(
            {
                "batch_key": "fence-P",
                "window_start_ms": BASE_TS,
                "window_cutoff_ms": BASE_TS + 20_000,
                "records": self.p_payload,
            }
        ).encode()
        code, _ = self.router.dispatch("POST", "/api/v1/stacks/commit", retry_body)
        self.assertEqual(code, 409)

        code_h, health = self.router.dispatch("GET", "/healthz")
        self.assertEqual(code_h, 200)
        self.assertEqual(health["epoch"], 2)

    def test_current_generation_commit_continues_with_monotonic_high_revision(self) -> None:
        epoch = self._rollback_after_old_branch()
        q_payload = _synthetic_records(505)
        result = self.pipeline.commit_stack_batch(
            "fence-Q", q_payload, BASE_TS, CUTOFF_TS,
            expected_revision=0, expected_epoch=epoch,
        )
        # History row rev1 was sealed; the new branch allocates rev2 (never reuses).
        self.assertEqual(result["receipt"]["revision"], 2)
        self.assertEqual(result["receipt"]["epoch"], epoch)
        state = self.pipeline.get_revisions_state()
        self.assertEqual(state["ledger"]["active_revision"], 2)
        self.assertEqual(state["ledger"]["epoch"], epoch)
        statuses = {r["revision"]: r["status"] for r in state["ledger"]["revisions"]}
        self.assertEqual(statuses[1], "rolled_back")
        self.assertEqual(statuses[2], "active")


class EpochPersistenceAndMigrationTest(unittest.TestCase):
    """Epoch fence survives reopen; databases from the old schema are migrated."""

    def test_epoch_persists_across_reopen(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = str(Path(tmp) / "ledger.sqlite3")
            store = MembraneWalStoreService(db_path)
            try:
                self.assertEqual(store.get_epoch(), 1)
                store.rollback_to_revision(0)
                self.assertEqual(store.get_epoch(), 2)
            finally:
                store.close()
            reopened = MembraneWalStoreService(db_path)
            try:
                self.assertEqual(reopened.get_epoch(), 2)
            finally:
                reopened.close()

    def test_legacy_schema_is_migrated_without_data_loss(self) -> None:
        import sqlite3

        with tempfile.TemporaryDirectory() as tmp:
            db_path = str(Path(tmp) / "legacy.sqlite3")
            conn = sqlite3.connect(db_path)
            conn.executescript(
                """
                CREATE TABLE membrane_revisions (
                  revision INTEGER PRIMARY KEY, batch_key TEXT NOT NULL, status TEXT NOT NULL,
                  cell_count INTEGER NOT NULL, exact_signature_json TEXT NOT NULL,
                  weights_json TEXT NOT NULL, reversal_count INTEGER NOT NULL,
                  created_ts_ms INTEGER NOT NULL);
                CREATE TABLE stack_commits (
                  batch_key TEXT PRIMARY KEY, revision INTEGER NOT NULL, status TEXT NOT NULL,
                  shard_json TEXT NOT NULL, report_json TEXT NOT NULL, created_ts_ms INTEGER NOT NULL);
                CREATE TABLE fouling_holds (
                  id INTEGER PRIMARY KEY AUTOINCREMENT, revision INTEGER NOT NULL, stack_id TEXT NOT NULL,
                  status TEXT NOT NULL, attenuation REAL NOT NULL, reason TEXT NOT NULL,
                  active INTEGER NOT NULL DEFAULT 1);
                INSERT INTO membrane_revisions VALUES
                  (0,'__genesis__','active',0,
                   '[0,"0/1","0/1","0/1","0/1","0/1","0/1"]','[0.5,0.3,0.2]',0,1700000000000);
                """
            )
            conn.commit()
            conn.close()

            store = MembraneWalStoreService(db_path)
            try:
                self.assertEqual(store.get_epoch(), 1)
                receipt = store.rollback_to_revision(0)
                self.assertEqual(receipt.epoch, 2)
                cols = {
                    str(row[1])
                    for row in store._conn.execute("PRAGMA table_info(membrane_revisions)")
                }
                self.assertIn("epoch", cols)
            finally:
                store.close()


class ThroughputAndMemoryStressTest(unittest.TestCase):
    """Massive commits with extreme fouling must not regress throughput/memory."""

    def test_many_commits_keep_monotonic_revisions_and_throughput(self) -> None:
        pipeline = ElectrodialysisPipeline(":memory:")
        batch_count = 120
        cells_per_batch = 24  # several cells per stack -> stable robust fouling stats
        foul_batches = 0
        try:
            t0 = time.perf_counter()
            for idx in range(batch_count):
                batch_base = BASE_TS + idx * 1_000_000
                records = _synthetic_records(9000 + idx, cells_per_batch, base_ts=batch_base)
                if idx % 25 == 0:
                    records = records + _fouled_records(base_ts=batch_base)
                    foul_batches += 1
                result = pipeline.commit_stack_batch(
                    f"stress-batch-{idx:04d}",
                    records,
                    batch_base,
                    batch_base + 60_000,
                    micro_chunk_size=2,
                )
                self.assertEqual(result["receipt"]["revision"], idx + 1)
            elapsed = max(1e-9, time.perf_counter() - t0)
            nominal_cells = batch_count * cells_per_batch
            throughput = nominal_cells / elapsed
            self.assertGreater(throughput, 500.0, f"throughput collapsed: {throughput:.1f} cells/s")
            state = pipeline.get_revisions_state()
            self.assertEqual(state["ledger"]["active_revision"], batch_count)
            self.assertEqual(state["ledger"]["total_active_commits"], batch_count)
            # Foul/zero-attenuation cells are excluded from the exact count; with
            # well-populated stacks no healthy cell is masked out.
            self.assertGreaterEqual(state["report"]["cell_count"], int(nominal_cells * 0.98))
            self.assertLessEqual(state["report"]["cell_count"], nominal_cells)
        finally:
            pipeline.close()

    def test_bench_command_reports_healthy_throughput_and_memory(self) -> None:
        report = run_bench_command(items=600, batches=20)
        self.assertEqual(report["total_cells"], 600)
        self.assertGreater(report["throughput_cells_per_sec"], 1_000.0)
        self.assertGreater(report["peak_memory_kb"], 0.0)
        # Generous ceiling guarding against pathological retention growth.
        self.assertLess(report["peak_memory_kb"], 256_000.0)

    def test_branch_fence_replay_all_checks_pass(self) -> None:
        report = DesaltVerifierService().run_branch_fence_replay()
        self.assertTrue(report["all_passed"], msg=json.dumps(report["checks"], indent=2))
        self.assertEqual(report["details"]["total"], 21)


if __name__ == "__main__":
    unittest.main()

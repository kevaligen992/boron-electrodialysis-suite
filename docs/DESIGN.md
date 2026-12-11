# Electrodialysis Boron Extraction & Desalination Calibration Design

## 1. Problem Context

In high-salinity salt-lake brine electrodialysis, dozens of ion-exchange membrane stacks report per-cell boron concentration, feed/diluate salinity, limiting current density, applied current, stack voltage, conductivity, and membrane resistance across asynchronous telemetry collectors. Downstream calibration of desalination efficiency weights faces five recurring numerical and state-consistency hazards:

- Future telemetry timestamps arriving early across collector clocks and leaking into an active cycle window.
- Acid-wash flush rows, disabled membrane slots, and zero-padded fixed-width records distorting cell counts, dispersion statistics, or weight updates.
- Large baseline salinity offsets causing floating-point cancellation when computing centered variance, or constant-reading cycles dividing by zero.
- Floating-point non-associativity causing single-item, microbatch, full-batch, reversed, shuffled, and sharded runs to diverge, and causing floating-point residual drift after late-shard retraction.
- Stale concurrent writers or rolled-back revisions leaving residual gradients or fouling holds inside downstream accumulators.

## 2. Layered DAG Architecture

All seven business modules live under `src/boron_electrodialysis/` with strict acyclic dependencies and public facade boundaries (`__init__.py`, `contracts.py`, `service.py`):

- Layer 0: `brine_cell_ingest` — causal cycle-window fencing (`window_start_ms <= sample_ts_ms <= window_cutoff_ms`), mask/padding/acid-wash exclusion, sentinel validation, deduplication, and canonical `(stack_id, cell_id, sample_ts_ms)` ordering.
- Layer 1: `ion_flux_align` — shifted centered dispersion scaling anchored to the invariant minimum of each active channel, zero-spread and empty-stack protection, and max-shifted exponential polarization weighting.
- Layer 2: `stack_shard_merge` — exact rational (`fractions.Fraction`) fixed-lattice quantization reducer guaranteeing exact associative/commutative merging across arbitrary partition schedules and exact subtraction on retraction.
- Layer 2: `fouling_quarantine` — robust median/MAD membrane resistance outlier detection, smooth attenuation vs. hard quarantine holds, max-shifted extreme conductivity score normalization, and strict revision gating.
- Layer 3: `voltage_accum` — exact additive microbatch gradient staging, Euclidean L2 norm clipping, polarity-reversal exponential learning-rate decay, and revision snapshot rollback.
- Layer 4: `membrane_wal_store` — SQLite WAL checkpoint ledger managing `membrane_revisions`, `stack_commits`, and `fouling_holds` with `BEGIN IMMEDIATE` optimistic concurrency, idempotent batch keys, retraction, and rollback.
- Layer 5: `desalt_verifier` — automated multi-schedule invariance suite, fault-replay suite, and `tracemalloc` bounded linear-memory probe.

## 3. Rollback & Retraction Consistency

When a commit fails mid-flight or an operator issues a rollback to `target_revision`, `ElectrodialysisPipeline` executes an atomic rollback across the SQLite WAL store (`membrane_wal_store`) and all three stateful downstream modules (`stack_shard_merge`, `fouling_quarantine`, and `voltage_accum`). Any staged microbatch gradients, newer fouling holds, and newer shard accumulations are discarded, restoring exact bit-level state at `target_revision`.

When a previously committed late shard must be retracted without rolling back later healthy commits, `stack_shard_merge` performs exact rational subtraction over the serialized `ExactStackAccumulator` retrieved from `stack_commits`, eliminating floating-point cancellation residue.

### 3.1 Cross-retraction rollback reconciliation

A rollback target may lie *before* a retraction revision (the rollback crosses the retraction point). The naive `revision > target` sealing leaves the retracted batch's `stack_commits.status='retracted'` and its origin-revision `fouling_holds.active=0` untouched even though the restored target snapshot again contains that batch and its holds — the batch can no longer be retracted and the ledger contradicts the reducer/weights. The rollback transaction therefore reconciles lifecycle state against the target prefix:

- commits born after the target become `rolled_back` (including commits already marked `retracted` inside the sealed segment);
- a `retracted` commit at or before the target is restored to `committed` unless a `retract:<batch_key>` revision exists at or before the target (a retraction belonging to the retained prefix);
- hold rows attached to batches effective at the target are reactivated, while holds of batches still retracted in the retained prefix stay inactive;
- the rollback receipt reports `restored_commits`/`restored_holds` counts for audit.

The pipeline then restores the exact target snapshots in all three in-memory modules; after a normal retraction it also aligns the quarantine hold dictionary with the ledger's effective active hold stack set. Repeating the cross-retraction rollback/retract cycle converges to the same state every time.

### 3.2 Version fencing adjudication: monotonic revisions plus branch epoch

After a rollback, late writers from the sealed branch must be intercepted without weakening numbering semantics. The system adjudicates the version-number tradeoff with a two-axis fence:

- **Revision** remains the intuitive, contiguous-at-the-tip checkpoint coordinate, but allocation is `MAX(revision)+1` over the entire history, so numbers are globally monotonic and never reused after rollback. Issuing a *higher* revision for the new branch makes any old cached revision token incapable of aliasing a new-branch revision; stale `expected_revision` checks fail closed.
- **Epoch** is a separate monotonic branch-generation counter in `ledger_meta`, stamped onto every revision and advanced by each rollback. Writers may present `expected_epoch` (exposed by health/revisions/receipts); a mismatch raises `EpochConflictError` (HTTP 409). The epoch distinguishes generations even when an old writer's base revision equals the rollback target's active revision.
- A batch key sealed as `rolled_back` is permanently fenced from same-key recommit in a later epoch (409), closing the silent resurrection path where a retried old-branch key without tokens used `INSERT OR REPLACE` to re-enter the new branch and advance the active tip.

All new fencing checks are O(1) primary-key/meta lookups inside the existing `BEGIN IMMEDIATE` transactions; rollback reconciliation is set-based over indexed revision columns, and the commit hot path retains its previous per-batch allocation and constant-size working state.

## 4. Phase-2 Extension Opportunities

1. **Multi-stage brine temperature compensation**: Extend `FluxAlignmentConfig` and `IonFluxAlignService` to incorporate Arrhenius viscosity/conductivity corrections across brine temperature profiles.
2. **Persistent snapshot hydration on cold start**: Replay active `stack_commits` and `fouling_holds` from `membrane_wal_store` during `ElectrodialysisPipeline.__init__` so restarted processes reconstruct in-memory accumulators automatically.
3. **Adaptive polarity-reversal scheduling**: Derive recommended reversal intervals from multi-revision fouling resistance slopes persisted in `fouling_holds`.

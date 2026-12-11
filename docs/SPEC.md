# API, Data Contracts, and Storage Specification

## 1. Telemetry Input Record Contract

Each element of `records` submitted to `POST /api/v1/stacks/commit` or `BrineCellIngestService.ingest_mappings` must provide:

| Field | Type | Description |
| --- | --- | --- |
| `cell_id` | `string` | Unique membrane-pair cell identifier |
| `stack_id` | `string` | Electrodialysis membrane stack identifier |
| `sample_ts_ms` | `integer` | Measurement epoch timestamp in milliseconds |
| `boron_mg_l` | `float` | Brine boron concentration (mg/L, >= 0) |
| `feed_salinity_g_l` | `float` | Feed brine salinity (g/L, > 0) |
| `diluate_salinity_g_l` | `float` | Diluate outlet salinity (g/L, >= 0) |
| `limiting_current_a_m2` | `float` | Limiting current density (A/m^2, > 0) |
| `applied_current_a_m2` | `float` | Applied operating current density (A/m^2) |
| `stack_voltage_v` | `float` | Measured membrane stack voltage (V) |
| `conductivity_ms_cm` | `float` | Brine electrical conductivity (mS/cm) |
| `membrane_resistance_ohm_cm2` | `float` | Effective membrane area resistance (Ohm*cm^2, > 0) |
| `active_mask` | `bool` | Optional (default `true`); `false` excludes cell |
| `acid_wash` | `bool` | Optional (default `false`); `true` excludes wash cycle |
| `is_padding` | `bool` | Optional (default `false`); `true` excludes padding slot |

## 2. HTTP Endpoints

### `GET /healthz`
Returns `200 OK` with `{"status": "ok", "active_revision": <int>, "epoch": <int>}`.

### `GET /routes`
Returns `200 OK` with the catalog of registered HTTP endpoints.

### `GET /api/v1/stacks/revisions`
Returns `200 OK` with:
- `ledger`: active revision, active branch `epoch`, active commit count, active fouling holds, and revision log (each revision row also carries its `epoch`).
- `report`: current reduced exact rational signature and desalination/boron metrics.
- `weights`: current calibrated 3-element weight vector and effective learning rate.

### `POST /api/v1/stacks/commit`
Request JSON:
```json
{
  "batch_key": "cycle-2026-001",
  "window_start_ms": 1733700000000,
  "window_cutoff_ms": 1733700600000,
  "expected_revision": 0,
  "expected_epoch": 1,
  "polarity_reversed": false,
  "micro_chunk_size": 2,
  "records": []
}
```
`expected_epoch` is optional; when present it must equal the ledger's active branch generation (see §5). Responses:
- `201 Created` on fresh commit with `receipt` (including `revision` and `epoch`), `ingest`, `alignment`, `fouling`, `report`, `voltage_step`, and `predicted_score`.
- `200 OK` with `idempotent_replay: true` if `batch_key` was already committed in the live state.
- `400 Bad Request` for malformed JSON or missing required fields.
- `409 Conflict` for optimistic concurrency mismatch (`expected_revision`), stale branch epoch (`expected_epoch`), stale membrane revision inside downstream services, or re-commit of a `batch_key` sealed by a rollback (`status='rolled_back'`).

### `POST /api/v1/stacks/retract`
Request JSON: `{"batch_key": "cycle-2026-001", "reason": "late_sensor_fault", "expected_epoch": 1}`.
`expected_epoch` is optional and fenced the same way as commits.
Returns `200 OK` with `retraction` (including `original_revision`, `retraction_revision`, `epoch`, and `deactivated_hold_stacks`), updated `report`, and `weights`, or `409 Conflict` if the key is missing, already retracted, sealed by rollback, or bound to a stale epoch.

### `POST /api/v1/stacks/rollback`
Request JSON: `{"target_revision": 1}`.
Returns `200 OK` with `rollback` (`previous_revision`, `target_revision`, `isolated_commits`, `isolated_holds`, `restored_commits`, `restored_holds`, new `epoch`, `restored_weights`), restored `report`, restored `weights`, and `active_holds`, or `409 Conflict` if `target_revision` is unknown or inactive. Every successful rollback advances the monotonic branch `epoch` by one and reconciles crossed retraction side effects (see §5).

## 3. SQLite WAL Schema

- `membrane_revisions(revision PK, batch_key, status, cell_count, exact_signature_json, weights_json, reversal_count, created_ts_ms, epoch)`
- `stack_commits(batch_key PK, revision, status, shard_json, report_json, created_ts_ms)` with `status` in `committed | retracted | rolled_back`.
- `fouling_holds(id PK AUTOINCREMENT, revision, stack_id, status, attenuation, reason, active)`
- `ledger_meta(meta_key PK, meta_value)`; the single `epoch` row stores the current branch generation as an integer string.

All write transitions execute inside explicit `BEGIN IMMEDIATE ... COMMIT` transactions with WAL journaling enabled for file-backed databases. Ledgers created by older builds are migrated in place: `membrane_revisions.epoch` is added with `DEFAULT 1` and the `ledger_meta` table is seeded with `epoch=1`.

## 4. Future Schema Extensions

- Optional `brine_temperature_c` column on telemetry records for seasonal viscosity compensation.
- Compact binary shard digest export endpoint for cross-plant checkpoint reconciliation.

## 5. Revision Numbering and Branch-Epoch Fencing Adjudication

After a rollback the system must (a) prevent late writes from the superseded branch from entering the new branch, and (b) keep batch status, isolation records, and ledger weights identical to the restored target state. The chosen adjudication is a **two-axis fence**:

1. **Revision numbers stay globally monotonic and are never reused.** The next allocated revision is `MAX(membrane_revisions.revision) + 1` over every row, including `rolled_back` history. The first commit after a rollback to revision `T` therefore receives a number greater than every revision of the sealed branch. This is the higher-version-number option: an old writer's cached revision token can never alias a new-branch revision, so stale `expected_revision` checks fail closed. The human-visible target pointer (`active_revision`) still names the exact restored checkpoint, preserving intuitive rollback semantics.
2. **A monotonic `epoch` (branch generation) advances on every rollback.** Each revision row is stamped with the epoch in which it was created; `ledger_meta.epoch` is the current fence. Upgraded writers echo `expected_epoch` (surfaced by `/healthz`, `/api/v1/stacks/revisions`, and every receipt); a mismatched token is a `409 EpochConflictError`. The epoch also disambiguates the shared prefix when an old writer legitimately knew the same `active_revision` as the rollback target.
3. **Batch-key lifecycle sealing.** A `stack_commits` row left in `rolled_back` by a rollback is sealed: retrying the same `batch_key` in the new generation is rejected with `409` even when the request omits both fence tokens, forcing the late data to be submitted under a fresh key. Rows restored by cross-retraction reconciliation return to `committed` and remain idempotently replayable.
4. **Cross-retraction rollback reconciliation.** When rolling back to `T`, the transaction seals rows with `revision > T`; it then restores to `committed` every `retracted` commit at `revision <= T` whose `retract:<batch_key>` revision lies beyond `T` (the retraction point was crossed), and reactivates `fouling_holds` rows attached to batches effective at `T`. Retractions inside the retained prefix keep their batches `retracted` and their holds inactive. The pipeline's three in-memory stateful modules restore their `T` snapshots in the same operation, and the retraction path aligns the in-memory hold set with the ledger's effective holds.

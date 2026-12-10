# API & Data Contract Specification

## 1. Core Candidate Record (`ColonyCandidate`)

| Field | Type | Constraints | Description |
| --- | --- | --- | --- |
| `colony_id` | `str` | non-empty | Unique coral specimen identifier |
| `guild_id` | `str` | non-empty | Taxonomic/functional guild key (e.g., `sps_acropora`) |
| `gallery_zone` | `str` | default `"main_reef"` | Exhibit sub-zone label |
| `acclimation_day` | `int` | `>= 0` | Acclimation day index checked against `cutoff_day` |
| `par_umol` | `float` | finite | Photosynthetically active radiation (umol/m^2/s) |
| `alkalinity_dkh` | `float` | finite | Carbonate alkalinity in dKH |
| `salinity_psu` | `float` | finite | Salinity in PSU |
| `flow_cms` | `float` | finite | Local flow velocity in cm/s |
| `thermal_stress` | `float` | finite | Thermal stress index |
| `allelopathy_score` | `float` | finite | Chemical competition index |
| `biotope_affinity` | `float` | finite | Baseline habitat compatibility score |
| `rank_features` | `list[float]` | finite, fixed dim (default 4) | Feature vector for linear biotope ranker |
| `is_quarantined` | `bool` | default `false` | Quarantine hold flag (zero contribution when true) |
| `is_padding` | `bool` | default `false` | Alignment padding flag (zero contribution when true) |
| `specimen_weight` | `float` | `> 0` | Positive colony biomass/size weight |

## 2. HTTP Endpoints

All responses use `application/json; charset=utf-8`.

### `GET /healthz`
Returns `200 OK` with `{"status": "ok", "service": "reef-tank-biotope", "journal_mode": "..."}`.

### `GET /routes`
Returns `200 OK` with `{"routes": [...]}` listing every registered method, path, and summary.

### `POST /api/v1/reef/commit`
Request JSON:
```json
{
  "tank_id": "atoll-lagoon-01",
  "idempotency_key": "cycle-2026-001",
  "expected_revision": 0,
  "expected_fence_epoch": 0,
  "cutoff_day": 45,
  "microbatch_size": 3,
  "candidates": []
}
```

Version fencing (post-rollback hardening): every tank carries a monotonic
`fence_epoch` that is incremented atomically by `POST /api/v1/reef/rollback`.
Clients MUST echo the `fence_epoch` they observed from `GET /api/v1/reef/revisions`
(or from a previous commit receipt) as `expected_fence_epoch` (the resource-style
alias `fence_epoch` is accepted as well). The server enforces
`(expected_revision, expected_fence_epoch)` inside the `BEGIN IMMEDIATE`
transaction: a stale epoch after a rollback is rejected with `409 Conflict` even
when the revision number coincides with the restored checkpoint, so lagging old
writes cannot penetrate the rolled-back branch. Requests that omit the fence
token keep the legacy same-process behaviour (the `expected_revision` optimistic
check is still enforced); new external integrations should always send the token.

Idempotency lifecycle: repeating the same `idempotency_key` with the same payload
digest while the stored commit is `committed` returns the original receipt with
`deduplicated: true` and never books a second revision. If the stored key is in a
terminal `rolled_back` (or `retracted`) state, the replay returns `409 Conflict`
with `error_type: "CommitVoidedError"` instead of a success receipt; the batch
content must be resubmitted under a fresh idempotency key against the current
revision/fence.

Responses:
- `200 OK`: Commit metadata (`revision_id`, `fence_epoch`, `deduplicated`, `guild_digest`, `weights`, `quarantined_guilds`, `effective_weights`).
- `400 Bad Request`: Malformed JSON, missing `tank_id`/`idempotency_key`, missing `expected_revision` (the server no longer silently defaults it to `0`), or invalid field types.
- `409 Conflict`: Optimistic concurrency mismatch, stale revision/fence, voided/retracted idempotency key replay, or idempotency key reused with conflicting payload digest.

### `GET /api/v1/reef/revisions?tank_id=<tank_id>`
Returns `200 OK` with `active_revision`, `fence_epoch`, `active_weights`, `revisions[]`, and `holds[]`.

### `POST /api/v1/reef/rollback`
Request JSON: `{"tank_id": "...", "target_revision": 1, "reason": "..."}`.
Returns `200 OK` with `from_revision`, `restored_revision`, `previous_fence_epoch`, `new_fence_epoch`, `invalidated_revisions`, `invalidated_commits`, and `restored_weights`. Returns `404` if revision does not exist or `409` on invalid forward rollback.

### `POST /api/v1/reef/retract`
Request JSON: `{"tank_id": "...", "idempotency_key": "...", "reason": "..."}`.
Returns `200 OK` with `retracted_guilds`, `removed_empty_guilds`, `retracted_colony_count`, `remaining_colonies`, and `post_retraction_digest`. Returns `404` if commit key is unknown or `409` if already retracted/rolled back.

### `POST /api/v1/reef/holds/cleanup` (alias `/api/v1/reef/holds/release`)
Request JSON: `{"tank_id": "..."}` (`tank_id` optional; omitted sweeps every tank).
Soft-releases (`bleach_holds.active = 0`) every active hold bound to a revision
whose `aquarium_revisions.is_active = 0` (the branches detached by rollback) or
whose revision row is missing. Holds on revisions still flagged active -- the
restored checkpoint, the live pointer, and quarantine records on the valid
branch -- are preserved, so branch isolation is not weakened. The sweep is
atomic, idempotent, and bounded by the hold count. Returns `200 OK` with
`tank_id`, `released_count`, `released_hold_ids`, `remaining_active_count`,
`invalid_revision_count`, and `criteria`. Equivalent library/CLI surfaces:
`AquariumWalStore.release_invalid_holds(tank_id=None)` (aliases
`cleanup_invalid_holds`, `purge_invalid_holds`),
`ReefBiotopePipeline.cleanup_invalid_holds(tank_id=None)` (alias
`release_invalid_holds`), and
`python3 -m reef_tank_biotope.cli cleanup-holds [--tank <id>] [--db <path>]`.

## 3. SQLite WAL Tables (`aquarium_wal_store`)

- `tank_fences`: Tracks active revision pointer and monotonic `fence_epoch` per `tank_id`.
- `aquarium_revisions`: Immutable version checkpoints with parent pointer, step index, serialized weights, and canonical guild digest.
- `biotope_commits`: Idempotent commit log storing payload digest, guild IDs, canonical candidate payload, and lifecycle status (`committed` / `retracted` / `rolled_back`).
- `bleach_holds`: Audit ledger for quarantined guilds, late retractions, and operator rollbacks.

## 4. CLI Subcommands

- `python3 -m reef_tank_biotope.cli demo`
- `python3 -m reef_tank_biotope.cli bench --items 240 --batches 12`
- `python3 -m reef_tank_biotope.cli fault-replay`
- `python3 -m reef_tank_biotope.cli cleanup-holds [--tank <tank_id>] [--db <path>]`
- `python3 -m reef_tank_biotope.cli serve --host 127.0.0.1 --port 8080 --db :memory:`

## 5. Future Contract Extensions

1. Versioned pagination cursor for `GET /api/v1/reef/revisions` when revision history exceeds thousands of cycles.
2. Optional `POST /api/v1/reef/parity` endpoint exposing on-demand parity verification across uploaded gallery manifests.

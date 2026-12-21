# Stability: Storage Contract

LedgerDB has consumers that read its storage directly instead of going through the CLI or the SDK. A desktop consumer, for example, computes stream paths itself, lists `state/` with `git ls-tree`, reads the SQLite sidecar with its own driver, and refuses repositories whose tree has unexpected roots. This page lists the storage and output surfaces those consumers depend on. They are frozen **now**, ahead of v1.0, in addition to the surfaces listed in [v1.0 Contract](Stability-V1).

The rule for every change is the same: **additive and opt-in**. New files, tables, columns, JSON fields and flags are allowed. Renaming, removing or changing the meaning of anything below requires a migration plan and an explicit release note, and existing repositories must keep working with the new binary.

## Git tree layout

| Surface | Contract |
| --- | --- |
| Tree roots | The tree of `refs/heads/main` contains only `documents` and `state`. Consumers reject other roots (at least one consumer's bootstrap reconciliation does). Metadata must not be added as a new root. |
| Stream hash | `HDSHash(collection, docID) = hex(sha256(collection + "/" + docID))`. |
| Stream paths | `documents/<collection>/DOC_<hash>` (flat) or `documents/<collection>/<hash[0:2]>/<hash[2:4]>/DOC_<hash>` (sharded); the same under `state/`. |
| Stream files | `HEAD` holds the path, relative to the stream, of the head transaction (`tx/<unixnano>_<op>.txpb` in append mode, `tx/current.txpb` in amend mode). `state/.../tx/current.txpb` always holds the latest state transaction (a snapshot or a tombstone). |
| Transactions | TxV3 protobuf bytes (see [v1.0 Contract](Stability-V1)); `parent_hash` is the SHA-256 of the parent transaction's stored bytes. Readers ignore `parent_hash` on state entries. Since 2026-12 a put or delete stores the same bytes in the stream and in `state/`, so both paths point to one git blob. |
| Format detection | A repository without `db.yaml` is detected from the tree: a `DOC_*` directly under a collection means flat, two levels of two hex characters means sharded, and `tx/current.txpb` inside a stream means amend. Consumers may rely on this rule, and the binary applies it too. |

## Git object storage

Only the logical content above is contracted, not how git stores it. Since 2026-12 a write stores the objects it creates in one pack (`objects/pack/pack-<sha1>.pack` and `.idx`, the standard version 2 formats; the index is byte-for-byte what `git index-pack` writes) instead of loose files, and compaction merges small packs. Any git implementation reads them. Consumers must not assume that recent objects are loose, and tools that decide when to gc by counting loose objects must count packs as well (`maintenance run --json` reports `pending_objects`).

## SQLite sidecar

The sidecar is a rebuildable projection, but this minimum is contracted because consumers query it directly:

- `ledger_index_state(id INTEGER PRIMARY KEY, last_commit TEXT, last_state_tree TEXT)`: one row with `id = 1`. `last_commit` equals the `refs/heads/main` commit the projection reflects.
- `collection_registry(collection TEXT PRIMARY KEY, table_name TEXT)`.
- Per-collection tables named by `collection_registry.table_name` with at least `doc_id`, `payload` (JSON; read with `CAST(payload AS TEXT)`), `tx_hash`, `tx_id`, `op`, `schema_version`, `updated_at` (Unix nanoseconds) and `deleted` (0/1).
- The file uses WAL journaling. Readers should open it read-only and tolerate `SQLITE_BUSY` during checkpoints.

Additional tables (`ledger_index_meta`, `ledger_index_violations`) and columns may appear at any time. The bytes of a freshly created empty sidecar are **not** contracted: they changed when WAL and `ledger_index_meta` became the default, and the file header records the version of the SQLite library that created it, so they change with every SQLite upgrade. Any consumer that fingerprints an empty sidecar must update that fingerprint when it upgrades LedgerDB; checking that the sidecar holds no documents is more robust.

## CLI JSON

The `--json` payloads and exit codes are contracted (see [v1.0 Contract](Stability-V1)). Consumers currently depend on:

- `doc get --json` → `{"doc", "tx_hash", "tx_id", "op"}`;
- `doc put|delete --json` → `{"commit", "tx_hash", "tx_id"}`;
- `status --json`;
- `index sync --json`;
- `inspect blob --json`;
- `integrity verify --json`.

Errors are written to stderr as JSON objects with `kind`, `message` and, since 2026-12, `retryable`. Exit codes are `1` internal, `2` validation, `3` not found and `4` conflict. Use `retryable` to decide whether to retry; do not match on message text.

The contract tests in `internal/cli/contract_test.go` freeze these shapes. A change that breaks them fails CI.

## Upgrading consumers

Consumers that pin the binary (for example by its release SHA-256) upgrade deliberately. Each release that touches a surface on this page lists it under **Storage contract** in its release notes, with the consumer-side change needed, if any.

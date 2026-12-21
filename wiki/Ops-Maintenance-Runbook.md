# Ops: Maintenance Runbook

This page is the routine that keeps a LedgerDB workspace fast and recoverable over years without a database administrator. It is written for small teams: every task is one command, every check has an exit code, and every incident has a playbook below.

Three facts drive the routine:

- **Every write adds one small pack** holding the objects it created (about 17 in the sharded layout). Compaction merges small packs on its own (geometrically, without blocking writers), so their number stays at a few dozen; it does not delta-compress them. Maintenance (git repack) does, which is what keeps the repository small on disk.
- **Reads do not depend on the size of the repository.** Objects are found by a binary search on the pack indexes on disk; no process loads the indexes into memory, so a one-shot CLI call costs the same after a year as after a month.
- **History is never deleted.** Growth is linear in writes. Plan capacity with the numbers below.

## Schedule

| When | Command | Why |
| --- | --- | --- |
| Always | Keep the application resident: Go SDK client, or `ledgerdb serve --stdio --index-db <db>` | Sub-millisecond reads from cached objects. `serve` also runs maintenance on its own when idle and keeps the sidecar at `main`. |
| Daily | `ledgerdb maintenance run --db <db>` (unless `serve` covers it) | Delta-compresses the packs writes added (and anything loose), expires reflogs, prunes unreachable objects older than two weeks, checkpoints the sidecar. |
| Daily | `ledgerdb doctor --db <db> --json` → monitoring | Exit 0 ok, 1 warn, 2 critical. |
| Daily | `ledgerdb integrity verify --incremental --fail-on-issues` | Verifies the documents changed since the last run; exit 4 on any issue. |
| Daily | `ledgerdb backup -o <file> --include-sidecar --sidecar-path <db>` then `ledgerdb backup verify <file>` | Archive plus proof that it restores and verifies. |
| Weekly | `ledgerdb integrity verify --deep --fail-on-issues` | Replays every patch; checks `state/` against the rebuilt documents. |
| Weekly | `ledgerdb maintenance run --fsck` | Object connectivity check. |
| Monthly | `ledgerdb maintenance run --full` | Consolidates packs; drops unreachable objects past the grace period. |
| Monthly | Restore drill on a spare machine from an off-site backup | Proves the off-site copy and the runbook work. |

Maintenance and gc take the repository's exclusive lock (`ledgerdb.lock`). Writers wait for it, up to 30 s, and then fail with a retryable "repository is busy" error. Run maintenance off-peak, or let `serve` run it when idle.

### cron

```cron
15 3 * * *  ledgerdb --repo /srv/ledger maintenance run --db /srv/ledger/index.db --json >> /var/log/ledgerdb/maintenance.log 2>&1
30 3 * * *  ledgerdb --repo /srv/ledger integrity verify --incremental --fail-on-issues --json >> /var/log/ledgerdb/verify.log 2>&1
45 3 * * *  f=/backups/ledger-$(date -u +\%Y\%m\%dT\%H\%M\%SZ).tar.gz && ledgerdb --repo /srv/ledger backup -o "$f" --include-sidecar --sidecar-path /srv/ledger/index.db && ledgerdb backup verify "$f"
*/10 * * * * ledgerdb --repo /srv/ledger doctor --db /srv/ledger/index.db --json > /var/lib/node_exporter/ledgerdb_doctor.json
```

Use a systemd timer or a Kubernetes CronJob with the same commands if that is how your hosts are managed. The commands are idempotent, and each one fails loudly (non-zero exit) when it cannot do its job.

## Doctor thresholds

| Check | Warn | Critical | Action |
| --- | --- | --- | --- |
| `loose_objects` | ≥ 5,000 | ≥ 50,000 | `maintenance run`. If it keeps coming back, schedule it more often. |
| `packs` | ≥ 64 | ≥ 256 | Every write adds a pack and compaction keeps a few dozen. More means compaction cannot run (something holds the repository lock for long periods) or maintenance never ran: `maintenance run`. |
| `stale_locks` | any lock older than 30 s | — | Usually a crashed writer. Writers reclaim abandoned ref locks automatically; delete the file only if the doctor still reports it after a minute. |
| `manifest` | missing or inconsistent with the tree | ambiguous | `ledgerdb repair manifest` (it detects the format from the tree; use `--layout`/`--history-mode` only when told the tree is ambiguous). |
| `gc_auto` | `gc.auto` not 0 | — | `git -C <repo> config gc.auto 0`. Automatic gc must not race writers; maintenance is explicit. |
| `remote` | ahead/behind `origin/main` | — | `ledgerdb sync`. |
| `sidecar` | behind `main` | — | `ledgerdb index sync --db <db> --mode state` (`--auto-rebuild` if the indexed commit no longer exists). |
| `maintenance` | never ran or stale | — | Run `maintenance run`. |

## Capacity envelope (measured)

From the scale harness (`bench/scale`) on an Apple M-series laptop with the measured team workload. The repository is restored to its generated state before every run.

| Age | Writes | Git objects | Cold CLI `doc get` (p50 / RSS) | Cold CLI `doc put`, `full` (p50 / RSS) | Resident `doc get` (`serve`, p50 / p95) | SDK put, `full` / `ordered` (p50) | Full sidecar rebuild |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 1 month | 31,950 | 532 K | 11.5 ms / 19 MiB | 24 ms / 24 MiB | 0.4 / 0.8 ms | 12.3 / 4.0 ms | 0.85 s / 164 MiB |
| 1 year | 388,725 | 6.46 M | 10.2 ms / 19 MiB | 27 ms / 25 MiB | 0.3 / 0.8 ms | 11.5 / 4.2 ms | 10.4 s / 490 MiB |

Latency no longer grows with the age of the repository: objects are found with a binary search on the pack indexes on disk, and each write stores its objects in one pack ([ADR: Pack reader and one pack per write](ADR-Pack-Storage)). Most of a cold CLI call is starting the process.

Before this release, the one-year repository measured:
- a cold `doc get` took 549 ms and 524 MiB: every process decoded all pack indexes;
- a full sidecar rebuild took 31.9 s and 1.7 GiB;
- an SDK put took 13 ms, without any durability flush.

`full` durability is the only level that flushes the device: about 5–9 ms per write on Apple SSDs, which is the cost of surviving a power loss. `ordered` keeps the crash-consistency ordering without that flush. The CLI and `serve` default to `full`; the Go SDK defaults to `ordered`.

## Upgrades

1. Read the release's `CHANGELOG.md` section, especially **Storage contract**.
2. For consumers that pin the binary (for example by SHA-256):
   - update the pin;
   - if the release changes sidecar creation, update any fingerprint of an empty `index.db` (hash and size).
3. Upgrade writers in one window. Mixed versions can share a repository: new behavior is additive. Run `ledgerdb doctor` on each host afterwards.

## Incident playbooks

**A write fails with `kind: conflict`.** Read `retryable` in the error JSON. `true` means a concurrent writer moved the head or held the lock: re-read the document and retry. `false` means it needs a decision: a sync conflict, an index state problem, or an integrity failure.

**Writes fail with "repository is busy".** Maintenance or gc holds the exclusive lock. Wait for it to finish; if it hangs, check for a stuck `git` process.

**`sync` reports conflicts.** The same document changed locally and on the remote. Nothing is discarded: the local commits are kept under `refs/ledgerdb/conflicts/<timestamp>`, and `main` is unchanged. Decide per workspace:
- `ledgerdb sync --on-conflict theirs` keeps the remote version of conflicting documents and replays the rest;
- `--on-conflict ours` writes the local version on top of the remote head.

**The sidecar is stale or reports violations.** Run `ledgerdb index sync --db <db> --mode state --auto-rebuild`. Duplicates for `unique` specs are listed in `ledger_index_violations`. Fix the documents; uniqueness is not enforced at write time.

**`db.yaml` is missing (fresh clone, manual copy).** The binary detects the format from the tree. Persist it with `ledgerdb repair manifest`.

**Integrity issues.** Stop writers and take a backup of the current state anyway. Then:
- inspect `git -C <repo> reflog refs/heads/main`: every ref move is logged, so the last good tip is recoverable;
- otherwise restore the newest backup that passes `backup verify`;
- re-run `integrity verify --deep --fail-on-issues`.

**Disk keeps growing.** First run `maintenance run --full`. History is append-only by design; compaction of cold, high-churn prefixes is a proposed design ([ADR: History Compaction](ADR-History-Compaction)), not yet available.

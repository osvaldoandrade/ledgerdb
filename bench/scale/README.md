# Scale harness

The scale harness answers one question: **does LedgerDB stay fast as a
workspace ages?** It generates a repository that reproduces the write profile
measured on a real production team workspace and measures the operations
that matter to desktop applications and to Go services.

Measured profile (16 days, Nov–Dec 2026): ~1,065 commits/day, ~16.7 git
objects per commit, 4,392 documents, p50 payload 0.7 KB, p99 815 KB, max
1.37 MB; hot run-record documents (140–260 KB) rewritten
in full up to 400 times while a run is live.

## Running

```sh
# PR-sized smoke run (seconds)
go test -tags scale -run TestScale -v ./bench/scale/

# One month of traffic, reusing the generated repository between runs
LEDGERDB_SCALE_PROFILE=month \
LEDGERDB_SCALE_CACHE=/tmp/ledgerdb-scale \
LEDGERDB_SCALE_OUT=/tmp/month.json \
  go test -tags scale -run TestScale -timeout 60m -v ./bench/scale/
```

Profiles: `smoke` (2 days), `month` (30 days), `measured` (16 days at real
payload sizes), `year` (365 days, ~6.5M objects), `three-years` (~19.5M
objects). `LEDGERDB_SCALE_PAYLOAD_SCALE` overrides the payload size factor.
Generation streams commits into `git fast-import`, so a year takes minutes.

A repository reused from `LEDGERDB_SCALE_CACHE` is reset before it is
measured: `main` goes back to the generated tip and `git repack -a -d` leaves
every object it reaches in one pack, so the packs that the writes of earlier
runs left do not make a later run search more pack indexes.

## Metrics

| Metric | Meaning |
|---|---|
| `git_objects`, `pack_bytes`, `idx_bytes` | Repository size. Reads binary search the pack indexes on disk, so `idx_bytes` is no longer memory a process spends. |
| `cold_cli_doc_get`, `cold_cli_doc_put` | One CLI process per operation (how the desktop calls LedgerDB today). Includes process start and pack index loading. |
| `warm_sdk_doc_get`, `warm_sdk_doc_put`, `warm_sdk_doc_put_full` | Long-lived process with the cached repository handle; puts with the SDK default (`ordered`) and with `full` durability. |
| `serve_doc_get` | Resident `ledgerdb serve --stdio` round trip (skipped when the binary has no `serve`). |
| `cli_index_sync_full`, `cli_index_sync_noop` | Rebuilding the SQLite sidecar from scratch, then a no-op incremental sync. |

## Budgets

Set `LEDGERDB_SCALE_BUDGET_<METRIC>_MS` (upper-case metric name) to fail the
run when that metric's p95 exceeds the budget, for example
`LEDGERDB_SCALE_BUDGET_COLD_CLI_DOC_GET_MS=25`;
`LEDGERDB_SCALE_BUDGET_<METRIC>_P50_MS` to bound its median instead, which
suits writes: on a shared runner a single write can stall behind the disk for
over 100 ms, and with ten samples that stall is the p95; and
`LEDGERDB_SCALE_BUDGET_<METRIC>_RSS_MIB` to fail it when the metric's
maximum resident memory exceeds the budget. Memory is the steadier signal for
one-shot processes, whose memory must not grow with the repository, but it
differs between platforms (about 55 MiB for a cold `doc get` on Linux, 19 MiB
on macOS), so budgets hold for one platform.

The nightly workflow (`.github/workflows/bench.yml`, job `scale`) runs the
`month` profile on ubuntu-latest with a budget for every latency metric (p95
for reads and index syncs, the median for writes) and memory budgets for the
one-shot CLI processes, and uploads the JSON report as an artifact. The
budgets sit at about three times the measured values: they catch costs that
grow with the repository. Relative regressions, a few percent
slower than the base, are the job of the performance gate
(`scripts/bench-gate.sh`), which runs on every pull request.

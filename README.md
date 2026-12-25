# LedgerDB

LedgerDB is a git-native immutable document database. It accepts JSON documents, serializes each write as a TxV3 protobuf blob, and commits the result to a bare git repository on local disk under optimistic concurrency control on `refs/heads/main`. The CLI is the primary surface; a Go SDK and a TypeScript SDK sit on top of the same core. A SQLite sidecar maintained by `ledgerdb index watch` projects the immutable commit log into per-collection tables so the same data is reachable through SQL. The substrate is a real git repository — `git log`, `git cat-file`, `git fetch`, and `git push` all work against it without modification — which means replication is whatever git already does, no consensus protocol, no service mesh, no broker.

That shape carries weight. There is no ledgerdb server process to run. There is no gRPC plane and no raft cluster. A multi-writer topology is a set of clones with a shared remote. `ledgerdb sync` fetches the remote, replays the local-only commits on top of it byte for byte (transaction hashes and every document's chain stay valid), and pushes. When the same document changed on both sides it stops, keeps the local commits under `refs/ledgerdb/conflicts/<timestamp>`, and lets you choose `--on-conflict theirs` or `--on-conflict ours`; nothing local is ever discarded. Offline writes are the default — you commit locally and synchronize when you have a network. The cost model and the failure model are the cost model and the failure model of git, plus one SQLite file per replica that wants SQL access.

This README is the project front door. The wiki at [github.com/osvaldoandrade/ledgerdb/wiki](https://github.com/osvaldoandrade/ledgerdb/wiki) is the deep reference; this file aims to get you installed, get you writing your first document, and point you at the right wiki page for the next step.

## Read this README in order

The sections below are arranged to be read top to bottom on a first pass. The "Quick paths" table is a shortcut for readers who already know what they want. The **Install** section explains the three supported install paths — the curl install script, the npm package, and `go install` — and what each one actually does. The **Quickstart** section walks through `ledgerdb init`, `collection apply`, `doc put`, `doc get`, and the optional `index watch` long-running process, with prose between commands explaining what is happening on disk. The **Architecture at a glance** section sketches the smart-client / dumb-storage split and links to the wiki's [Architecture Overview](https://github.com/osvaldoandrade/ledgerdb/wiki/Concepts-Architecture-Overview) for the deep version. The **Wiki and documentation** section is the map into the project wiki, which is the single source of truth for design, operations, and reference documentation. The **Release cadence** section is the contract: when do you get a new minor, where does it land, and what does the pre-v1.0 caveat mean for breakage. The **License** and **Contributing** sections are pointers to the governance documents.

## Quick paths

| Intent | Start here |
| --- | --- |
| I want to install LedgerDB | [Install](#install) |
| I want to write my first document | [Quickstart](#quickstart) |
| I want SQL queries over my documents | Run `ledgerdb index watch` (see [Quickstart](#quickstart)) and read [Run With Sidecar Index](https://github.com/osvaldoandrade/ledgerdb/wiki/Get-Started-Run-With-Sidecar-Index) |
| I want multiple writers via git remotes | [Run Distributed](https://github.com/osvaldoandrade/ledgerdb/wiki/Get-Started-Run-Distributed) |
| I want a container | [Run In Docker](https://github.com/osvaldoandrade/ledgerdb/wiki/Get-Started-Run-In-Docker) |
| I want to understand the architecture | [Architecture Overview](https://github.com/osvaldoandrade/ledgerdb/wiki/Concepts-Architecture-Overview) |
| I want the full CLI reference | [SDK CLI Reference](https://github.com/osvaldoandrade/ledgerdb/wiki/SDK-CLI-Reference) |
| I want to embed LedgerDB in a Go service | [Go SDK](https://github.com/osvaldoandrade/ledgerdb/wiki/SDK-Go-SDK) |
| I want to call LedgerDB from Node | [TypeScript SDK](https://github.com/osvaldoandrade/ledgerdb/wiki/SDK-TypeScript-SDK) |
| I want to tune throughput | [Tuning Knobs](https://github.com/osvaldoandrade/ledgerdb/wiki/Performance-Tuning-Knobs) |
| I want the v1.0 stability contract | [v1.0 Contract](https://github.com/osvaldoandrade/ledgerdb/wiki/Stability-V1) |
| I want to keep a workspace healthy for years | [Operating LedgerDB over the years](#operating-ledgerdb-over-the-years) and [Maintenance Runbook](https://github.com/osvaldoandrade/ledgerdb/wiki/Ops-Maintenance-Runbook) |
| I read the repository or sidecar directly | [Storage Contract](https://github.com/osvaldoandrade/ledgerdb/wiki/Stability-Storage-Contract) |

## Install

There are three supported install paths. Each lands the same `ledgerdb` binary in your `PATH`; the difference is who builds it and where the bytes come from.

### Path 1: curl the install script

```sh
curl -fsSL https://raw.githubusercontent.com/osvaldoandrade/ledgerdb/main/install.sh | sh
```

The script is the canonical install path on macOS, Linux, and Windows-via-Git-Bash. It fetches the source at `LEDGERDB_REF` (default `main`), builds the CLI with your local Go toolchain (Go and git must be installed), stamps the version into the binary, and copies it into the first writable directory on `PATH`. If you want a prebuilt, checksummed binary instead, download it from the [GitHub Releases](https://github.com/osvaldoandrade/ledgerdb/releases) page (each release ships `SHA256SUMS.txt`) or use the npm package below. The script honours a handful of environment variables for non-default deployments: `LEDGERDB_REF` selects a git ref other than `main` (useful for pinning to a specific tag), `LEDGERDB_BIN_DIR` overrides the install directory, `LEDGERDB_BIN_NAME` renames the binary, and `LEDGERDB_PKG` selects a Go package other than the default `./cmd/ledgerdb`. The script itself lives at `install.sh` in this repository; read it before piping to `sh` if your environment requires that.

### Path 2: npm

```sh
npm install -g @osvaldoandrade/ledgerdb
```

The npm package at [`@osvaldoandrade/ledgerdb`](https://www.npmjs.com/package/@osvaldoandrade/ledgerdb) is the same binary wrapped in a postinstall download script and a TypeScript shim. After the package installs, `npx ledgerdb` and `ledgerdb` (when installed with `-g`) both resolve to the downloaded binary. The npm path is also how the TypeScript SDK gets its CLI dependency: the SDK shells out to the binary the postinstall script downloaded. Two environment knobs are relevant. `LEDGERDB_BIN` points the wrapper at a preinstalled binary and skips the download. `LEDGERDB_SKIP_DOWNLOAD=1` does the same in CI environments where the download path is blocked. The wrapper source and the postinstall script live in `npm/` in this repository.

### Path 3: build from source

```sh
go install github.com/osvaldoandrade/ledgerdb/cmd/ledgerdb@latest
```

Or, if you have the repository checked out:

```sh
make build      # produces ./build/ledgerdb
make install    # copies to $PREFIX/bin (defaults to /usr/local or /opt/homebrew)
```

`go install` is the fastest path for contributors with a working Go toolchain. `go install` and the Go SDK need Go 1.26 or later, the `go` line of `go.mod`. Release binaries are built with the Go of its `toolchain` line, currently go1.27.5, which the default `GOTOOLCHAIN=auto` downloads automatically. The Makefile target builds both the CLI and the C-shared core library used by foreign-language SDKs, falling back to a static archive on platforms where shared mode is unsupported. The Makefile is the canonical source for build flags — read `Makefile` for the full target list, including `make build-core-shared` and the `PREFIX`/`BINDIR`/`LIBDIR` overrides for `make install`.

### Verifying the install

```sh
ledgerdb --version
ledgerdb version --json
ledgerdb --help
```

The first two commands print the embedded build version (`version --json` adds the commit and build date); the last prints the command tree. If `ledgerdb` is not on your `PATH` after install, the most common cause is that `~/.local/bin` or `/opt/homebrew/bin` is not in your shell profile — fix the profile, not the install.

### Verifying a release

Each file of a release after v0.3.0 comes with signed SLSA build provenance. Through Sigstore, GitHub signs a statement that [`release.yml`](.github/workflows/release.yml) built the file from the release tag, and keeps that statement with the repository. The commands below fail unless the file is byte for byte what that workflow built from that tag. Replace `vX.Y.Z` with the release you downloaded:

```sh
gh attestation verify ledgerdb-linux-amd64 --repo osvaldoandrade/ledgerdb \
  --cert-identity https://github.com/osvaldoandrade/ledgerdb/.github/workflows/release.yml@refs/tags/vX.Y.Z
```

Without the GitHub CLI, check the same provenance with [cosign](https://docs.sigstore.dev/cosign/) and the release's `provenance.sigstore.json`:

```sh
cosign verify-blob-attestation --bundle provenance.sigstore.json --type slsaprovenance1 \
  --certificate-identity https://github.com/osvaldoandrade/ledgerdb/.github/workflows/release.yml@refs/tags/vX.Y.Z \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com \
  ledgerdb-linux-amd64
```

- **Checksums.** `SHA256SUMS.txt` names each binary `dist/<file>`. Strip the prefix to check the files you downloaded: `sed 's|dist/||' SHA256SUMS.txt | sha256sum --check --ignore-missing` (on macOS, `shasum -a 256` instead of `sha256sum`). The provenance covers `SHA256SUMS.txt` too.
- **SBOMs.** `ledgerdb-<os>-<arch>.cdx.json` is the CycloneDX 1.6 SBOM of that binary. It lists the Go version and every module linked into it, with each module's license as detected evidence. The SBOMs are covered by the provenance too. Scanners take the file directly, for example `grype sbom:ledgerdb-linux-amd64.cdx.json` or `trivy sbom ledgerdb-linux-amd64.cdx.json`.
- **npm.** The package carries npm provenance from [`npm-publish.yml`](.github/workflows/npm-publish.yml). In a project that installs it, `npm audit signatures` checks the registry signature and the provenance. The workflow publishes through npm trusted publishing, with no stored token, once the package has a trusted publisher on npmjs.com; until then it falls back to a granular npm token kept as the repository secret `NPM_TOKEN`. The binary that its postinstall downloads, `bin/ledgerdb-bin` (`.exe` on Windows) in the package directory, is the release file. The postinstall checks it against `SHA256SUMS.txt`, and `gh attestation verify` accepts it too.

## Quickstart

The Quickstart creates a bare git repository, declares one collection with a schema and a couple of indexes, writes a document, reads it back, and (optionally) starts the SQLite sidecar so you can query the same document with SQL. Each step explains what is happening on disk so the commands stop being magic.

### Step 1: Initialize a repository

```sh
ledgerdb init --name "LedgerDB" --repo ./ledgerdb.git --layout sharded --history-mode append
```

`init` creates a bare git repository at the path you give it and writes its manifest, `db.yaml`, into the repository directory. git does not version `db.yaml`: `ledgerdb clone` recreates it from the documents. The manifest names the deployment, fixes the on-disk **layout** (`sharded` spreads documents across two levels of hex-prefix directories so no single directory grows past ~256 entries; `flat` keeps everything in one directory and is fine for collections under ten thousand documents), and fixes the **history mode** (`append` preserves every revision and is the right default for any audit-bound workload; `amend` replaces each document's transaction and makes every commit a new root, so only the latest state of each document remains reachable; such commits never fast-forward a remote, so today `amend` suits only repositories that do not sync). Both choices are properties of the repository and survive every subsequent operation. The on-disk layout and the history-mode semantics are documented in detail at [Storage Layout](https://github.com/osvaldoandrade/ledgerdb/wiki/Concepts-Storage-Layout) and [History Modes](https://github.com/osvaldoandrade/ledgerdb/wiki/Concepts-History-Modes).

### Step 2: Declare a collection

Run these commands from the directory containing `ledgerdb.git` and this repository's sample [`schemas/task.json`](schemas/task.json). The schema declares the task fields used below: `title`, `status`, `assignee`, and `priority`. If you installed only the binary, create `schemas/task.json` first; `ledgerdb schema scaffold tasks --minimal --output ./schemas/task.json` creates a starter object schema.

```sh
ledgerdb collection apply tasks \
  --repo ./ledgerdb.git \
  --schema ./schemas/task.json \
  --indexes "status,assignee" \
  --sync=false
```

`collection apply` creates (or updates) the collection definition at `ledgerdb.git/collections/tasks/`, writing `schema.json` and `indexes.json`. The `--schema` file must exist before you apply it. Pass `--repo ./ledgerdb.git` on subsequent commands too: the default is the current directory (`.`), and `init --repo` does not change that default. `--sync=false` keeps this example local. The SQLite sidecar creates expression indexes on the declared JSON fields; composite indexes and unique constraints are supported — see [Indexing](https://github.com/osvaldoandrade/ledgerdb/wiki/Concepts-Indexing) for the syntax.

### Step 3: Write and read documents

```sh
ledgerdb doc put tasks "task_0001" --repo ./ledgerdb.git --sync=false \
  --payload '{"title":"Ship v1","status":"todo","priority":"high"}'
ledgerdb doc get tasks "task_0001" --repo ./ledgerdb.git
ledgerdb doc patch tasks "task_0001" --repo ./ledgerdb.git --sync=false \
  --ops '[{"op":"replace","path":"/status","value":"done"}]'
ledgerdb doc log tasks "task_0001" --repo ./ledgerdb.git
```

Each `doc put` canonicalizes the JSON payload, serializes it into a TxV3 protobuf blob, writes the blob into the git object database, updates the relevant state-tree paths, and commits the result against `refs/heads/main` using compare-and-swap. If another writer raced you and won the CAS, the command retries with exponential backoff (up to five attempts in all; see [Tuning Knobs](https://github.com/osvaldoandrade/ledgerdb/wiki/Performance-Tuning-Knobs) for the knobs). `doc get` reads the latest state directly from the state tree. `doc patch` applies an RFC 6902 JSON patch and writes a new transaction whose parent is the previous one — the chain is what makes the ledger verifiable. `doc log` walks that chain and prints every revision of the document. The TxV3 wire format and the on-disk layout are documented at [TxV3 Format](https://github.com/osvaldoandrade/ledgerdb/wiki/IO-TxV3-Format) and [Git Object Layout](https://github.com/osvaldoandrade/ledgerdb/wiki/IO-Git-Object-Layout).

By default, `doc put` and `doc patch` synchronize with `origin`: before the write they fast-forward `main` to the remote when that is safe (local commits are never discarded), and after the write they run the same integration as `ledgerdb sync` (replay on top of the remote if it moved, then push). A conflict is reported with exit code 4 and the conflicting documents; the local write stays committed and preserved. Pass `--sync=false` (or set `LEDGERDB_AUTO_SYNC=false`) to keep everything local; this is the right choice on a laptop with no remote configured. Commit signing is opt-in via `--sign` or `LEDGERDB_GIT_SIGN=1`, and follows your local git signing configuration — see [Integrity and Verification](https://github.com/osvaldoandrade/ledgerdb/wiki/Concepts-Integrity-And-Verification) for what signing actually buys you.

### Step 4 (optional): Attach the SQLite sidecar

```sh
ledgerdb index watch \
  --repo ./ledgerdb.git \
  --db ./index.db \
  --mode state \
  --interval 1s \
  --fast
```

`index watch` is a long-running process that keeps the sidecar current (`ledgerdb serve --stdio --index-db` does the same for the writes it runs itself). It polls the repository, applies new changes to a SQLite database at the path you give it, and (optionally) exposes Prometheus metrics and an audit log. Once it is running, you can query the same data through SQL:

```sh
sqlite3 ./index.db "SELECT doc_id, payload FROM collection_tasks WHERE json_extract(payload, '$.status') = 'done';"
```

The default mode (`--mode state`) reads from the state tree and applies only the documents that actually changed since the last pass, which is O(changes) rather than O(history). The other mode, the meaning of `--fast`, `--batch-docs` and `--batch-commits`, and the tradeoff between replication lag and SQLite fsync cost are documented in [Run With Sidecar Index](https://github.com/osvaldoandrade/ledgerdb/wiki/Get-Started-Run-With-Sidecar-Index) and on [Tuning Knobs](https://github.com/osvaldoandrade/ledgerdb/wiki/Performance-Tuning-Knobs). The full SQLite schema and the rules for what is and is not a stable column are at [SQLite Schema](https://github.com/osvaldoandrade/ledgerdb/wiki/IO-SQLite-Schema).

### Step 5: The REPL

For interactive exploration, `ledgerdb repl --repo ./ledgerdb.git` opens a session in which each line is a `ledgerdb` subcommand without the `ledgerdb` prefix, run against the same repository (`--repo` and `--json` carry over): `doc get tasks task_0001`, `doc log tasks task_0001`, or `query explain "<sql>"` to inspect the SQLite query plan against your indexes. The REPL does not run SQL itself; query the sidecar with the Go SDK or any SQLite client. The REPL is documented at [REPL and Query Explain](https://github.com/osvaldoandrade/ledgerdb/wiki/SDK-REPL-And-Query-Explain).

This is the entire happy path. Every other command — `integrity verify`, `inspect blob`, `maintenance gc`, `maintenance snapshot`, `backup`, `restore`, `truncate` — is documented in the [SDK CLI Reference](https://github.com/osvaldoandrade/ledgerdb/wiki/SDK-CLI-Reference).

## Operating LedgerDB over the years

LedgerDB is meant to be run by small teams for a long time without a database administrator. Five habits keep a workspace fast and recoverable as it ages; each maps to one command. The full routine, with thresholds and incident playbooks, is in the wiki page [Ops: Maintenance Runbook](https://github.com/osvaldoandrade/ledgerdb/wiki/Ops-Maintenance-Runbook).

### Keep one process warm instead of spawning one per call

A one-shot CLI call no longer pays for the age of the repository: objects are looked up with a binary search on the pack indexes on disk, so a cold `doc get` costs about the same after a year (~13 ms, ~19 MiB on the measured team workload of ~1,065 writes per day) as after a month (~12 ms). Most of that is starting a process. A resident process answers the same read in under a millisecond (p50 0.4 ms) and keeps decoded objects cached.

Applications should therefore keep LedgerDB resident. Go services use the Go SDK client for the lifetime of the service. Other languages use `ledgerdb serve --stdio`, a JSON Lines protocol (`{"id", "args"}` in, `{"id", "exit_code", "stdout", "stderr"}` out) that runs the same commands with the same JSON output in-process. The TypeScript SDK uses it automatically and falls back to one process per call on older binaries. Add `--index-db <path>` to keep the SQLite sidecar at `main` after every write, so readers never need a separate `index sync`.

### Run maintenance and watch the doctor

Every write stores its objects in one small pack, and compaction merges those packs automatically (geometric merging, without blocking writers). `ledgerdb maintenance run` delta-compresses history (git repack), expires reflogs, prunes unreachable objects with a two-week grace period, optionally runs `git fsck` (`--fsck`) and checkpoints the sidecar (`--db`). It takes the repository's exclusive lock, so it never races a writer. `serve` runs it on its own when idle; Go services call `client.Maintain(ctx, ledgerdbsdk.MaintainOptions{})` from a daily job (and `client.Doctor(ctx)` for health checks); anything else should run it daily from cron or a systemd timer, with `--full` once a month. `ledgerdb doctor --json` reports loose objects, pack count, stale locks, manifest consistency, remote divergence, sidecar lag and the age of the last maintenance, and exits 0, 1 or 2 (ok, warn, critical) so it can feed monitoring directly.

### Verify integrity continuously

`ledgerdb integrity verify --incremental --fail-on-issues` checks only the documents changed since the last successful run and exits 4 when it finds a problem; run it nightly. Run `--deep` weekly: it replays every patch and checks that `state/` matches the rebuilt document.

### Back up, then prove the backup restores

`ledgerdb backup -o ledger.tar.gz --include-sidecar --sidecar-path index.db` writes a self-describing archive (git bundle, `db.yaml`, `collections/`, `migrations/`, and a consistent sidecar snapshot) with a SHA-256 for every file, atomically. `ledgerdb backup verify ledger.tar.gz` restores it into a temporary directory and runs a deep integrity verify. A backup that has not been verified is a hope, not a backup; run the verify after every scheduled backup.

### Know the guarantees

- **Durability.** The ref always moves with git's lockfile protocol. The CLI and `serve` default to `full` and the Go SDK to `ordered` (set `Config.Durability` to `ledgerdbsdk.DurabilityFull` when every acknowledged write must survive a power loss). With `--durability full`, a write's objects and the new ref value are ordered by a write barrier before the ref moves and the device is flushed once before the write returns, so an acknowledged write survives a power loss. `ordered` keeps the barrier but skips the device flush: a crash never corrupts the repository, but the last writes before a power loss may be lost (the guarantee SQLite gives by default on macOS, at a fraction of the cost there). `relaxed` keeps only the atomic ref update (bulk imports).
- **Concurrency.** Writers in one process are serialized; writers in different processes use compare-and-swap with backoff and share a repository lock that maintenance takes exclusively.
- **Data quality.** `collection apply --enforce-schema` makes puts, patches and reverts validate against the collection schema and record the schema version in each transaction. `unique` index specs are reported in the sidecar's `ledger_index_violations` table; uniqueness is not enforced at write time.

Capacity numbers come from the scale harness in [`bench/scale`](bench/scale/README.md), which generates repositories with the measured team workload for one month, one year or three years and runs nightly in CI.

## Architecture at a glance

LedgerDB is shaped as a **smart client, dumb storage** system. All correctness logic — schema validation, CAS retry, TxV3 serialization, conflict detection, integrity verification — lives in the client (the CLI binary, the Go SDK, or whatever speaks the same internal interface). The storage layer is a bare git repository with no custom hooks and no daemon. Reads walk the state tree directly; writes go through optimistic concurrency control on `refs/heads/main`. The SQLite sidecar is a downstream projection: it can be rebuilt from the repository at any time, and a corrupt sidecar is never a data-integrity event because the canonical bytes are in git.

```mermaid
flowchart LR
    CLI[ledgerdb CLI]
    GoSDK[Go SDK<br/>pkg/ledgerdbsdk]
    TSSDK[TypeScript SDK<br/>@osvaldoandrade/ledgerdb]
    Core[Core services<br/>internal/app + internal/infra]
    Git[(Bare git repo<br/>refs/heads/main)]
    SQLite[(SQLite sidecar<br/>index.db)]
    Remote[(Remote origin<br/>any git host)]

    CLI --> Core
    GoSDK --> Core
    TSSDK -.shells out.-> CLI
    Core -->|TxV3 blobs + CAS| Git
    Core -->|tail commit log| SQLite
    Git <-->|fetch / push| Remote
```

The deep version of this diagram — including the state tree, the manifest, the integrity chain, and the failure semantics under concurrent writers — is at [Architecture Overview](https://github.com/osvaldoandrade/ledgerdb/wiki/Concepts-Architecture-Overview).

A note on what LedgerDB is **not**. There is no LedgerDB server. There is no gRPC API surface. There is no built-in raft or paxos. "Replication" in LedgerDB means "git remotes." If you want strict multi-writer linearizability you put the writes through a single instance; if you want eventual consistency you give every replica a remote and let them push and pull. The wiki page [Replication](https://github.com/osvaldoandrade/ledgerdb/wiki/Concepts-Replication) is explicit about what the resulting consistency model is.

## Wiki and documentation

The wiki at [github.com/osvaldoandrade/ledgerdb/wiki](https://github.com/osvaldoandrade/ledgerdb/wiki) is the single source of truth for design, operations, and reference documentation. It is organised into eight sections, each with an overview page and a set of topical pages. The [wiki Home](https://github.com/osvaldoandrade/ledgerdb/wiki/Home) is the entry point; the [Quick paths](#quick-paths) table above is the same table the wiki Home uses, abbreviated for the README.

The load-bearing reference pages — the ones the README and the issue templates link directly:

- [v1.0 Contract](https://github.com/osvaldoandrade/ledgerdb/wiki/Stability-V1) — the explicit list of surfaces v1.0 will freeze (TxV3 wire format, CLI command surface, public Go SDK types, manifest schema) and the surfaces that remain mutable (everything under `internal/`, the SQLite sidecar schema, log message strings).
- [Tuning Knobs](https://github.com/osvaldoandrade/ledgerdb/wiki/Performance-Tuning-Knobs) — the field guide for tuning throughput: when to choose sharded vs. flat layout, the cost of signing, the `index watch` interval / jitter / batch trade, snapshot policy, and the CAS retry policy.
- [Deprecation Policy](https://github.com/osvaldoandrade/ledgerdb/wiki/Stability-Deprecation) — how surfaces are removed: deprecation warnings first, then removal on the next minor (pre-v1.0) or the next major (post-v1.0).
- [PITR](https://github.com/osvaldoandrade/ledgerdb/wiki/Ops-PITR) — point-in-time recovery using the immutable history.
- [Replication and HA](https://github.com/osvaldoandrade/ledgerdb/wiki/Ops-Replication-HA) — the practical patterns for multi-writer replication on top of git remotes.
- [Alerts](https://github.com/osvaldoandrade/ledgerdb/wiki/Ops-Alerts) — the recommended Prometheus alerts for an `index watch` deployment.
- [Blobs](https://github.com/osvaldoandrade/ledgerdb/wiki/Ops-Blobs) — the planned binary-blob design layered on `git-lfs`.

Design decisions are recorded as ADR pages in the wiki (for example [ADR: Pack reader and one pack per write](https://github.com/osvaldoandrade/ledgerdb/wiki/ADR-Pack-Storage) and [ADR: History Compaction](https://github.com/osvaldoandrade/ledgerdb/wiki/ADR-History-Compaction)). The storage surfaces that external readers depend on are frozen in [Storage Contract](https://github.com/osvaldoandrade/ledgerdb/wiki/Stability-Storage-Contract). Check the open GitHub issues before opening a feature request to see whether someone is already on it.

## Release cadence

LedgerDB ships on a predictable, low-ceremony cadence.

Releases are cut deliberately: pushing a `vX.Y.Z` tag (or running the release workflow manually, which tags the next patch version) runs the full test suite, builds every platform with the version stamped into the binary, publishes the GitHub Release with `SHA256SUMS.txt`, an SBOM per binary and signed provenance, and publishes the npm package. Merging to `main` does **not** release; every pull request runs the CI workflow (build, vet, lint, race-enabled tests, shell tests, govulncheck) and the performance gate first. The gate ([`.github/workflows/bench.yml`](.github/workflows/bench.yml)) runs the benchmarks of [`bench/gate.conf`](bench/gate.conf) on the pull request and on its base on one runner, and fails when the pull request makes LedgerDB significantly slower; every night the same comparison runs between `main` and the latest release, so small slowdowns cannot add up between releases. Every week, [`vulnerabilities.yml`](.github/workflows/vulnerabilities.yml) scans `main` and the binaries of the latest release with govulncheck. It also checks that releases are built with the newest patch of a supported Go release. Dependabot proposes dependency updates, which go through the same checks as any other pull request. Changes that touch a surface listed in the [Storage Contract](https://github.com/osvaldoandrade/ledgerdb/wiki/Stability-Storage-Contract) are called out in [`CHANGELOG.md`](CHANGELOG.md).

Releases are produced by [`.github/workflows/release.yml`](.github/workflows/release.yml), always on the release tag. A manual run on `main` only pushes the next patch tag and starts the workflow again on it. The steps are:

1. A job without write access runs the tests, then [`scripts/release-build.sh`](scripts/release-build.sh). The script builds the CLI for every supported platform and writes `SHA256SUMS.txt` and a CycloneDX SBOM per binary. CI runs the same script on every pull request.
2. A second job signs SLSA build provenance for every file and attaches the files to a GitHub Release, along with the provenance bundle.
3. The workflow then starts [`.github/workflows/npm-publish.yml`](.github/workflows/npm-publish.yml) on the tag. It publishes the npm package [`@osvaldoandrade/ledgerdb`](https://www.npmjs.com/package/@osvaldoandrade/ledgerdb) with npm provenance, so that the `npm install -g` install path stays current with each tag. It authenticates through npm trusted publishing when the package has a trusted publisher, and otherwise with the `NPM_TOKEN` secret.

The npm package carries no binary: on install it downloads the one for its platform from the GitHub Release and checks it against `SHA256SUMS.txt`. A failed npm publish can therefore be retried on its own, without rebuilding the release: run `gh workflow run npm-publish.yml --ref vX.Y.Z`. That runs the workflow as the tag has it. When that copy cannot publish, as for v0.3.1 and v0.3.2, main's copy publishes the release: `gh workflow run npm-publish.yml --ref main -f tag=vX.Y.Z`. It refuses unless `npm/ledgerdb` on main is the one at the tag, and the provenance of that package names the workflow at main. [Verifying a release](#verifying-a-release) shows how to check the provenance, checksums, SBOMs and npm package. The install script (`install.sh`) builds from source and does not use releases.

The TypeScript SDK in [`packages/sdk-typescript`](packages/sdk-typescript) downloads, on install, the CLI release of its own version. The pull request that adds a release to `CHANGELOG.md` therefore also bumps the SDK (`npm version X.Y.Z --no-git-tag-version` in that directory); a test fails until the two match.

The pre-v1.0 caveat applies while the series is still `0.x`: minor releases may include breaking changes. When they do, the release notes call them out explicitly and link migration guidance, and the change goes through the deprecation flow on [Deprecation Policy](https://github.com/osvaldoandrade/ledgerdb/wiki/Stability-Deprecation) wherever feasible. [v1.0 Contract](https://github.com/osvaldoandrade/ledgerdb/wiki/Stability-V1) is the canonical statement of what v1.0 will freeze and what stays mutable. Once v1.0 is tagged, LedgerDB adopts strict semantic versioning — major bumps for any change to a frozen surface, minor bumps for additive changes, patch bumps for behaviour-preserving fixes.

## License

LedgerDB is licensed under the terms in [`LICENSE`](LICENSE) at the repository root.

## Contributing

Issues and pull requests are accepted on GitHub at [github.com/osvaldoandrade/ledgerdb](https://github.com/osvaldoandrade/ledgerdb). Before sending a PR, read the documents that define how the project is run:

- [`CONTRIBUTING.md`](CONTRIBUTING.md) — development environment setup, project layout, the conventional-commit rules, branch naming, and the DCO sign-off requirement (`git commit -s` is mandatory).
- [`SECURITY.md`](SECURITY.md) — the coordinated-disclosure policy, the supported-versions matrix, and the severity rubric. Do not file public issues for security bugs.

Small PRs land fastest. The repository follows the rule of thumb in `CONTRIBUTING.md` §3.1: if you cannot summarize the change in one sentence without the word "and", split it.

# Refactor plan: clean architecture

This is the plan of the refactor on the branch `refactor/clean-arch`. It
records where the code stood when the work began, the architecture it moves
to, the rules the code must follow, and the work packages with their files and
dependencies. `docs/refactor/REVIEWS.md` records the review rounds.

## 1. What must not change

The refactor changes how the code is organised and written. It does not change
what LedgerDB does.

- **External behaviour.** The public Go packages (`pkg/ledgerdb`,
  `pkg/ledgerdbsdk`), the CLI (commands, flags, defaults, output, exit codes),
  the configuration (environment variables, `db.yaml`, collection files) and
  every error a caller can see keep their form.
- **Data.** The format on disk (git tree layout, TxV3 bytes, canonical JSON,
  refs, pack files, the SQLite sidecar schema, backup archives), durability,
  atomicity, ordering and hashes stay as they are. A repository or sidecar
  written by an earlier release opens and reads the same way.
- **Tests.** No test is deleted, skipped or weakened, not even a duplicate. A
  test moves with the code it tests, and its assertions stay. Dead code that
  only a test pins stays, and says so, unless the test can move to the code
  that replaces it.
- **Defects.** A defect found during the refactor is fixed when the current
  behaviour crashes, corrupts or loses data, leaks a secret, or contradicts
  the code's own documented contract; every pinned output, CLI text and JSON,
  exit code, error text, public API and the format on disk stay as they are.
  Each such fix is a behaviour change in a defect case and is recorded in
  `REVIEWS.md` with the round that asked for it. Anything else a review
  reports as a bug is recorded for `main`, not changed here.
- **Dependencies.** A new module needs a written reason. None is planned.
- **Speed.** No operation gets slower. `scripts/bench-gate.sh main` compares
  the branch with `main` on the benchmarks of `bench/gate.conf`.
- **Minimum Go.** The module still builds with Go 1.26, the `go` line of
  `go.mod`.

## 2. The gate

Every work package ends with the gate green, and every merge into the branch
is followed by a full run. All five commands must exit 0:

```sh
gofmt -l .                 # prints nothing
go vet ./...
go build ./...
go test -race ./...
golangci-lint run ./...    # the repository's linter; it runs staticcheck
```

They run with the toolchain of `go.mod` (`GOTOOLCHAIN=go1.27.5`).
`.golangci.yml` enabled errcheck, govet, ineffassign, staticcheck and unused
when the refactor began. Since R2-13 it also enables errorlint, revive
(`exported`, `package-comments`), nolintlint, and funlen and gocognit with
their limits at the largest values the code that ships has, so the standard
cannot erode unnoticed. It leaves `internal/thirdparty/` out, and test files
out of errorlint, funlen and gocognit.

## 3. Where the code stood (commit 1f2d940)

The gate was green: no file listed by gofmt, vet, build and race tests passed,
0 lint issues.

### 3.1 Packages

Lines exclude tests. Coverage is each package's own tests, by statement.

| Package | Role | Files | Lines | Test lines | Coverage |
| --- | --- | ---: | ---: | ---: | ---: |
| `cmd/ledgerdb` | process entry | 1 | 11 | 0 | 0% |
| `pkg/ledgerdb` | public entry of the CLI | 2 | 10 | 0 | 0% |
| `pkg/ledgerdbsdk` | public Go SDK | 7 | 1687 | 1110 | 76.5% |
| `internal/domain` | entities, value objects, errors | 11 | 415 | 180 | 37.0% |
| `internal/app/chain` | hash chain of a document | 5 | 566 | 725 | 88.1% |
| `internal/app/collection` | collection schemas and policies | 5 | 252 | 216 | 79.0% |
| `internal/app/doc` | put, patch, delete, revert, get, log | 13 | 1484 | 1923 | 82.7% |
| `internal/app/doctor` | health report | 2 | 573 | 239 | 87.8% |
| `internal/app/dr` | backup, restore, truncate | 7 | 1608 | 1427 | 83.7% |
| `internal/app/index` | sidecar sync and watch | 7 | 1445 | 1613 | 78.9% |
| `internal/app/inspect` | decode a transaction blob | 4 | 98 | 76 | 85.0% |
| `internal/app/integrity` | verify chains | 3 | 692 | 936 | 89.1% |
| `internal/app/maintenance` | gc, snapshot, maintenance run | 7 | 775 | 1083 | 84.4% |
| `internal/app/migrate` | ordered migrations | 1 | 325 | 202 | 82.5% |
| `internal/app/paths` | repository path | 2 | 26 | 0 | 0% |
| `internal/app/repo` | init, clone, status, repair manifest | 7 | 440 | 501 | 90.8% |
| `internal/app/stats` | stats and diff | 5 | 538 | 342 | 80.2% |
| `internal/infra/gitrepo` | git repository adapter | 37 | 9794 | 9386 | 73.0% |
| `internal/infra/packread` | pack file reader | 4 | 1235 | 782 | 76.2% |
| `internal/infra/sqliteindex` | SQLite sidecar | 2 | 1061 | 837 | 74.4% |
| `internal/infra/sqlitemaint` | sidecar maintenance and probe | 1 | 136 | 140 | 90.2% |
| `internal/infra/txv3` | TxV3 protobuf codec | 2 | 421 | 153 | 47.2% |
| `internal/infra/schema` | JSON Schema validation | 2 | 145 | 75 | 73.7% |
| `internal/infra/canonicaljson` | canonical JSON | 1 | 38 | 401 | 100% |
| `internal/infra/jsonpatch` | RFC 6902 patches | 1 | 27 | 19 | 66.7% |
| `internal/infra/ident` | ULID generator | 1 | 25 | 0 | 0% |
| `internal/infra/filesystem` | schema files on disk | 1 | 21 | 0 | 0% |
| `internal/infra/hash` | SHA-256 | 1 | 13 | 0 | 0% |
| `internal/cli` | cobra commands | 32 | 5870 | 3828 | 63.1% |
| `internal/platform` | clock and logger | 3 | 81 | 68 | 42.9% |
| `internal/buildinfo` | version stamped at link time | 1 | 64 | 0 | 0% |
| `internal/tools/clidoc` | CLI reference generator | 2 | 503 | 291 | 88.2% |
| `internal/thirdparty/jsonschema` | vendored library | 11 | 4510 | 111 | 45.4% |

About 31,000 lines of first-party code in 1,075 functions, and 28,000 lines of
tests.

### 3.2 Dependencies between layers

The layering was already close to the target:

- `internal/domain` imported nothing but the standard library.
- Every `internal/app/*` package imported only `domain` and other `app`
  packages, and declared its ports as small interfaces of its own.
- `internal/infra/*` imported `domain` and the `app` packages whose ports it
  implements.

What broke the rule:

| # | Finding | Where |
| --- | --- | --- |
| F1 | A use case package holds a framework and I/O: Prometheus collectors, an HTTP server and the audit log file. | `internal/app/index/metrics.go`, `audit.go` |
| F2 | Use cases do file I/O themselves: tar, gzip, temporary files, renames, directory walks. | `internal/app/dr/backup.go`, `restore.go`, `archive.go`; `internal/app/migrate/service.go` |
| F3 | A use case reads link-time build information. | `internal/app/dr` imports `internal/buildinfo` |
| F4 | The driving adapter wires the driven adapters: every command builds its use case from `gitrepo`, `sqliteindex`, `txv3`, `hash` and the rest (about 100 references). | `internal/cli/*.go` |
| F5 | The CLI and the SDK name adapter types for synchronisation, manifests and maintenance instead of ports. | `gitrepo.SyncOptions`, `SyncResult`, `ConflictPolicy`, `LoadManifest`, `DetectStreamFormat`, `ReadMainHead`, `ObjectStats` |
| F6 | The CLI classifies errors of adapters and of go-git by naming them. | `internal/cli/errors.go` |
| F7 | Mutable package-level state: the cache of repository handles, the background compaction registry, fetch locks, the cached git version, switches and hooks that tests set. | `internal/infra/gitrepo` (`repoCache`, `compactions`, `fetchLocks`, `gitVersionCache`, `backgroundCompaction`, `repoCacheDisabled`, `directPacksDisabled`, `closePackFilesWhenIdle`, `gcLockTimeout`, `writeLockTimeout`, seven `*Hook` variables); `internal/infra/packread` (`testHookOpenIndex`); `internal/infra/schema` (`compiledSchemas`) |
| F8 | Commands register themselves from `init` functions into a package-level slice. | `internal/cli/registry.go` |
| F9 | The SDK and the CLI wire the same use cases twice. | `pkg/ledgerdbsdk`, `internal/cli` |
| F10 | Most functions and types have no comment; none states its cost. Several functions are long; `gitrepo/sync.go` has 1,773 lines. | everywhere |

### 3.3 Hot paths

The paths `bench/gate.conf` measures, and the code they run:

| Path | Code |
| --- | --- |
| read a document | `app/doc` get, `app/chain`, `gitrepo/tx_read.go`, `repocache.go`, `infra/packread` |
| write a document (put, patch) | `app/doc` services, `infra/canonicaljson`, `infra/txv3`, `gitrepo/tx_store.go`, `packwrite.go`, `refupdate.go`, `durability*.go`, `packcompact.go` |
| one CLI process per call | `internal/cli` start-up (`root.go`, `execute.go`), manifest load |
| resident process | `internal/cli/cmd_serve.go` |
| index sync, full and incremental | `app/index/service.go`, `gitrepo/index_source.go`, `state_walk.go`, `infra/sqliteindex` |
| snapshot compaction | `app/maintenance` snapshot, `app/chain` |

## 4. Target architecture

```
cmd/ledgerdb ──► pkg/ledgerdb ──► internal/wire ──► internal/infra/*  ──► internal/app/* ──► internal/domain
                      │                 │  │                                   ▲
                      └──► internal/cli ┴──┼───────────────────────────────────┘
                                           ▼
pkg/ledgerdbsdk ─────────────────► internal/wire/core ──► internal/infra/*, internal/app/*, internal/domain
```

Dependencies point inwards only. The directory names stay (`app` holds the use
cases, `infra` the driven adapters): the performance gate pairs benchmarks by
package path, so renaming the packages would leave the refactor without a
measurement against `main`.

| Ring | Packages | May import | Must not |
| --- | --- | --- | --- |
| Domain | `internal/domain` | standard library without I/O | any I/O package, any other module, any other package of this one |
| Use cases | `internal/app/*` | `domain`, other `app` packages, standard library without I/O | `os`, `os/exec`, `net`, `net/http`, `database/sql`, `archive/*`, `compress/*`, any other module, `infra`, `cli`, `wire`, `platform`, `buildinfo` |
| Driven adapters | `internal/infra/*`, `internal/platform` | `domain`, `app` (the ports and their types), the standard library, other modules | `cli`, `wire`, `pkg` |
| Driving adapter | `internal/cli` | `domain`, `app`, `buildinfo`, cobra and pflag | `infra`, `platform`, go-git, SQLite, `wire`, `pkg` |
| Composition roots | `internal/wire`, `internal/wire/core`, `pkg/ledgerdb`, `pkg/ledgerdbsdk`, `cmd/ledgerdb` | everything inside | each other, except `pkg/ledgerdb` → `wire`, `wire` → `wire/core`, `pkg/ledgerdbsdk` → `wire/core` and `cmd` → `pkg/ledgerdb` |

`internal/archtest` holds a test that reads the imports of every non-test
file of the module and fails on any import outside this table, so the rule
cannot erode.

Decisions:

- **Ports belong to their consumer.** Each use case package keeps declaring
  the interfaces it calls, small and named for what it needs. The CLI declares
  the interfaces it needs from the composition root, one per command family.
- **One composition root for the CLI.** `internal/wire` is the only package
  that names both the CLI and the driven adapters. `pkg/ledgerdb.Execute`, the
  public entry that `cmd/ledgerdb` calls, hands it to `cli`. The wiring is
  manual: constructors and struct literals.
- **The SDK is a composition root too.** `pkg/ledgerdbsdk` is the entry for
  programs that embed LedgerDB, so it builds its own graph, from the
  constructors it shares with the CLI's root, in `internal/wire/core`. They
  live apart from `internal/wire` because that package imports the CLI and
  its command-line framework (cobra), which a program that embeds the SDK
  must not link.
- **State has an owner.** The process-wide state of the git adapter moves into
  one value, `gitrepo.Runtime`, which a composition root creates and every
  store receives. Tests give their hooks to the runtime they create.
- **Vocabulary of synchronisation lives in the domain.** `ConflictPolicy`, the
  sync options and the sync result are domain types; adapters and drivers
  share them without importing each other.
- **Errors are classified by the layer that owns them.** Adapters return
  domain errors, or wrap theirs so that `errors.Is` matches a domain error,
  with the text a caller sees unchanged. The CLI maps domain and use case
  errors to exit codes from a table.

Out of scope: `internal/thirdparty/jsonschema` (a copy of an upstream library,
kept close to upstream; see its README) and generated code
(`internal/infra/txv3/tx.pb.go`).

## 5. Code standard

- **Layers.** As in section 4. The domain has no I/O and no framework.
- **Interfaces.** Small, declared by the consumer. Functions accept
  interfaces and return structs. A strategy where algorithms are
  interchangeable, an adapter for every external I/O, an explicit registry
  where there is a real extension point. An abstraction needs a real
  variation or a test boundary behind it: no layer that only forwards calls.
- **Style.** Compact and algorithmic: short functions, linear flow, early
  returns, plain structs and slices, tables of data instead of chains of
  `if` and `switch`, short names in short scopes. No boilerplate, trivial
  getters, single-use helpers or dead code. Compact is not cryptic.
- **Comments.** Every package, type and function says its purpose, its
  invariants, what it requires and guarantees, its errors, its concurrency,
  and why it is built the way it is. A function with a loop, recursion, a
  relevant allocation or I/O states `Time: O(...) | Space: O(...)` and defines
  its variables. A comment never repeats the code.
- **Errors and concurrency.** Errors are wrapped with `%w`. I/O takes a
  `context.Context`. Every goroutine has an owner, a way to cancel it and an
  end. No mutable global state.

## 6. Work packages

A package is one commit. Packages of one batch touch disjoint files and run in
parallel, each in its own git worktree; the main agent merges them one at a
time and runs the gate after each. A package that depends on another waits for
it.

### Phase 0: characterization tests (tests only, before any change)

| WP | Scope | Files |
| --- | --- | --- |
| C1 | Pure packages: hashes and paths of documents, names, manifest defaults, error texts; SHA-256, ULIDs, schema source, JSON Patch, TxV3 decoding and validation, logger, build information | new `*_test.go` in `internal/domain`, `internal/app/paths`, `internal/infra/{hash,ident,filesystem,jsonpatch,txv3}`, `internal/platform`, `internal/buildinfo` |
| C2 | CLI surface: text output and exit code of every command, error rendering, and a golden copy of the generated CLI reference | new `*_test.go` and `testdata/` in `internal/cli`, `internal/tools/clidoc` |
| C3 | Repository on disk: tree layout and file names of every write in both layouts and history modes, commit messages, refs, `db.yaml` and collection files, the maintenance record; functions without tests | new `*_test.go` in `internal/infra/gitrepo` |
| C4 | Use cases under 85% and the sidecar: SQL schema, rows, state table | new `*_test.go` in `internal/app/{collection,index,stats,doc,migrate,dr}`, `internal/infra/{sqliteindex,schema}` |
| C5 | Public API and formats: exported API of `pkg/ledgerdbsdk` and `pkg/ledgerdb`, SDK errors, backup archive layout, pack reader | new `*_test.go` in `pkg/ledgerdbsdk`, `pkg/ledgerdb`, `internal/app/dr` (archive), `internal/infra/packread` |

### Phase 1: structure (contracts first, in series; then in parallel)

| WP | Fixes | Scope | Depends on |
| --- | --- | --- | --- |
| S0 | contracts | Domain vocabulary shared across layers: synchronisation (`ConflictPolicy`, `SyncOptions`, `SyncResult`), `Durability`, the errors drivers classify (repository busy, invalid durability, ambiguous format, invalid prune) and the names of LedgerDB's files in the git directory. Every use is rewritten; no alias is left behind | C1–C5 |
| S1 | F1 | Metrics and audit log move to `internal/infra/telemetry`; `app/index` keeps `Observer` | S0 |
| S2 | F2, F3 | Archive and file mechanics of backup, restore and migrations move behind intent-level ports with adapters in `internal/infra`; the version is injected | S0 |
| S3 | F7 | `gitrepo.Runtime` owns the handle cache, compaction, fetch locks, git version, timeouts and hooks; the schema cache belongs to its validator; `packread` hook becomes an option | S0 |
| S4 | F4, F5, F6, F8, F9 | `internal/wire`; `cli.Deps` and its per-family interfaces; error table; explicit command table; SDK built from `wire/core` | S1, S2, S3 |
| S5 | section 4 | `internal/archtest` enforces the import rules | S4 |

S1, S2 and S3 touch disjoint files and run in parallel.

### Phase 2: standard (in parallel, after the structure)

Each package brings its files to section 5: comments with invariants and
costs, short functions, tables, `%w`, contexts, owned goroutines, no dead
code. Exported names other packages use are frozen.

| WP | Files |
| --- | --- |
| P1 | `internal/domain`, `internal/app/{paths,chain,inspect}`, `internal/platform`, `internal/buildinfo`, `cmd`, `pkg/ledgerdb` |
| P2 | `internal/app/doc` |
| P3 | `internal/app/{index,collection,migrate}` |
| P4 | `internal/app/{dr,integrity}` |
| P5 | `internal/app/{maintenance,doctor,stats,repo}` |
| P6 | `internal/infra/gitrepo`: store, repository cache and runtime, locks, refs, durability, pack writing and compaction, transaction read and write, tree edits (`store.go`, `runtime*.go`, `repocache.go`, `repolock*.go`, `refupdate.go`, `ledger_refs.go`, `durability*.go`, `fsretry*.go`, `packwrite.go`, `packcompact.go`, `tx_store.go`, `tx_read.go`, `tree_edit.go`, `blob_read.go`) |
| P7 | `internal/infra/gitrepo`: synchronisation and remotes (`sync*.go`, `push.go`, `clone.go`, `remote.go`, `auth.go`, `index_source.go`) |
| P8 | `internal/infra/gitrepo`: the rest (`maintenance.go`, `gc.go`, `doctor.go`, `stats.go`, `truncate.go`, `bundle.go`, `manifest.go`, `format_detect.go`, `collection.go`, `status.go`, `state_walk.go`, `stream_list.go`) |
| P9 | `internal/infra/{packread,sqliteindex,sqlitemaint}` |
| P10 | `internal/infra/{txv3,schema,canonicaljson,jsonpatch,ident,filesystem,hash,telemetry}` and the adapters S2 adds |
| P11 | `internal/cli`: root, execution, errors, usage, output helpers, `serve`, `repl` |
| P12 | `internal/cli`: the commands (`cmd_*.go` but `serve` and `repl`) |
| P13 | `pkg/ledgerdbsdk`, `internal/wire`, `internal/wire/core`, `internal/archtest`, `internal/tools/clidoc`, `tests/sdk_example` |
| P14 | Tests and benchmarks: helpers, names and comments of `*_test.go` and `bench/`, without changing what they assert |

### Phase 3: review rounds

After each round of work the gate runs, the branch is measured against `main`,
and three independent reviewers read the same commit. Their findings are
recorded in `REVIEWS.md` and become the next packages.

### Phase 3, round 2: the recommendations of round 1

Round 1 reviewed `4d4ee12`; `REVIEWS.md` holds the three reviews, whose items
are named here by reviewer and number (A1 is item 1 of reviewer A). Every item
is implemented, or refused for a reason recorded in `REVIEWS.md` when the
round closes. Contracts change first, in series (R2-1, then R2-5a, then
R2-5b); the other packages run in parallel on disjoint files, in three
batches: R2-6a, R2-8 and R2-10; then R2-6b, R2-7 and R2-10b, which build on
the git runner, the atomic writer and the use cases of the first; then R2-9,
because the sync package adds the class of its "committed, not published"
error to the CLI's error table, a file the CLI package rewrites, and beside
it R2-11, which moves the git adapter's files and so waits for every package
that edits them. Where those two meet they keep to one side each: the names
the CLI's tests import from the adapter stay where they are, R2-11 adds only
its own rows to the import rules, and only new files to `internal/platform`.
R2-9 takes the logger out of the CLI's imports: it comes through a family of
its dependencies, like every other adapter. R2-11 leaves `gitrepo` as the
document store and puts what needs neither a repository handle nor a document
in four packages below it, none of which imports it: `gitexec` (the git
program), `objstore` (objects, packs, refs and the repository lock), `remote`
(tokens, push, fetch, clone) and `maint` (the file work of maintenance).
R2-12 runs as two halves on disjoint files: the suites (every `*_test.go`
outside `bench` and `tools`, `internal/testutil`) and the benchmarks with
their gate (`bench`, `tools`, new benchmark files). R2-13 runs alone after
both, because its sweeps may touch every file. R2-14 closes the round with
the defects the packages of the round found in code they did not own and
reported instead of fixing; it runs alone, before the second review.

Items that span packages are split by file. The due policy of A14, the
doctor verdict of B7 and the remedies of A16 are added by R2-10 and adopted
by the CLI in R2-9. The truncate parts of C48 and B29 and the `Since`
classification of C44 are R2-6b's. Sync's copies of the next-transaction
rule (B6), of the tree editor (B10) and of the transaction file name (A6)
go in R2-7, which owns `tree_edit.go` with the sync files. The backup
package's directory flush (A6) and duplicates (B28) are R2-10b's.

| WP | Items | Files | After |
| --- | --- | --- | --- |
| R2-1 path | A5, A21 (path name, clock), B31, C32 (selector rules), B19/C37 (plan references in godoc) | every package that takes a repository path: `internal/app`, `internal/infra/gitrepo` (signatures), `internal/wire`, `internal/cli`, `pkg`, `bench`, `internal/archtest` | round 1 |
| R2-2 sidecar | B5, C19, C20, C13 (statements), B22, C42 (store.go), A3 (read of one row), C37 (sidecar) | `internal/infra/sqliteindex`, `internal/infra/sqlitemaint` | round 1 |
| R2-3 packs | C46, C33 (packread), B23 (packread), C42 (packread), B20 (packread) | `internal/infra/packread` | round 1 |
| R2-4 adapters and tools | C21 (audit adapter), C43 (telemetry), C36, C35 (benchgate), C50 (release), C49 (encoder), B22 (txv3) | `internal/infra/{telemetry,txv3}`, `internal/buildinfo`, `tools` | round 1 |
| R2-4b metrics | C36 (client_golang initialised in every process: the binary no longer links it; the scrape stays byte for byte) | `internal/infra/telemetry` | R2-4 |
| R2-T0 test time | the git adapter's independent tests run in parallel, so a busy machine no longer pushes the package past go test's 10-minute limit | `internal/infra/gitrepo/*_test.go` | R2-3 |
| R2-5a use-case contracts | A23, B17 (shared vocabulary), B6 (next transaction), A10 (history mode in the write), A12, B9, C28 (declared ports), A11, C31 (schema bytes, policy service), A13, B10, C48 (ports structs, codecs built once), A16 (sentinels), C14 (one id generator) | ports, types and constructors of `internal/app`, `internal/domain`, the store side of `internal/infra/gitrepo`, `internal/infra/{filesystem,ident}`, `internal/wire`, and their callers | R2-1..4 |
| R2-5b roots and CLI ports | A22, B26 (roots only connect, query-explain use case), A3, C24 (SDK reads through the sidecar, index specs for both roots), A2, B7, C24 (index API), A9, B12 (contexts on I/O), B5 (fold), A19, B26, C40 (process struct, value receivers, forwarders), C29 (CLI ports) | `internal/wire`, `internal/cli`, `pkg`, the parts of `internal/infra/{sqliteindex,sqlitemaint,gitrepo}` and `internal/app/{index,integrity,repo}` these need, `internal/archtest` | R2-5a, R2-2 |
| R2-6a git core | A8, B4, C9 (one git runner, whose environment is a test boundary so the git adapter's tests can run in parallel), A7, B11, C10, A6 (one atomic writer, names, hashes), C2, C7, C26 (signing, push), B16 | `internal/infra/gitrepo` but `sync*.go`, `internal/infra/hash`, the shared file helpers in `internal/platform` | R2-5b |
| R2-8 SDK | B15, C22, C25, A20, A4/C43 (lazy process), A2/B7/C24 (watch loop), C50 (example) | `pkg/ledgerdbsdk` but `doc.go`, `sync.go`; `tests/sdk_example` | R2-5b |
| R2-10 use cases | C4, C13 (index), C15, C45, C47, C16, B7 and A16 (doctor verdict, remedies), A14 (due policy), C48 (the 10-method port), B28, B8, C28, C39, C38 (doc), B29, C44 (wrapping) | `internal/app` but `dr` and `truncate`, `internal/infra/sqliteindex`, the wiring of what it changes | R2-5b |
| R2-6b git performance | B3, C1, C3, C11, C12, C14, C13 (state walk), B2, C41, C45 (compaction), C48 and B29 (truncate, both sides), C44 (`Since` classification) | `internal/infra/gitrepo` but `sync*.go`, `push.go`, `tree_edit.go`; `internal/app/truncate`; the constants it shares with `internal/domain`, `internal/app/{doctor,stats}`; the compaction hook in `internal/wire/core` | R2-6a, R2-10 |
| R2-7 sync | A1, B1, C30, A2/B7 (auto-sync), C5, C8, B13, C26 (sync), C45 (sync), C10 (fetch), C12 (fetch), C47 (sync), B19 (sync), B25 (refspecs), B15 and C23 (the SDK's write-then-sync and Push), B6, B10 and A6 (sync's copies of the next transaction, the tree editor, the file name) | `internal/infra/gitrepo/sync*.go`, `push.go`, `tree_edit.go`, a new use case in `internal/app`, the stream-directory predicate in `internal/domain`, `internal/wire/remote.go`, `internal/cli/{autosync,cmd_sync}.go` and the class of its error in `internal/cli/errors.go`, `pkg/ledgerdbsdk/{doc,sync}.go` | R2-6a, R2-10 |
| R2-9 CLI | C6, B14, C29, A14 (serve calls the use cases and the due policy), C27, A4/B25/C43 (logger, streams), C45 (serve), C47 (buffered stats, serve's write-through), B24, B23/C42, B22, C44, C39, C48 (scaffold), C21, C38, B7 (doctor verdict), A16 (short hashes), B29 (metrics output) | `internal/cli` but the sync files, `internal/platform`, `pkg/ledgerdb`, `cmd`, `internal/archtest` | R2-10, R2-7 |
| R2-10b backup and restore | C17, C18, C10 (restore), A6 (directory flush), B28, C47 (staging), C48, B29, C42, C39, B22 (dr parts) | `internal/app/dr`, `internal/infra/backupfile` | R2-6a |
| R2-11 git packages | A6 (split), B16, C41, C42 (gitrepo) | `internal/infra/gitrepo` | R2-6b, R2-7 |
| R2-12 tests | A18, B30, B31, C33, C34, C35 (benchmarks), C50 (benchmarks), C51 | `*_test.go`, `bench`, `internal/testutil` | R2-11 |
| R2-13 lint | B32, A17, B27, C44 (wrapping), A15 (rationales), B21/C39 (dead code no test pins), B18, B19, B20, C37, C38 (sweep) | `.golangci.yml` and what it reports | R2-12 |
| R2-14 found defects | defects the round's packages reported outside their files: what a write returns when its flush fails after the ref moved, a sync resolution written after a failed read, usage mistakes reported after a fetch, audit flush errors dropped, a clone that accepts what a fetch refuses, a backup source outside the repository | the files of each defect | R2-13 |

Refused, for the reasons recorded in `REVIEWS.md`: the parts of A4 and C23
that add exported names to the SDK (its API is frozen); the part of C43 that
drops a repository's handles when its last SDK client closes (clients made
per operation rely on them); the `[]error` table of A19 (it brings back an
init function measured in the peak memory of every CLI process); every part
of A13, A15, A18, B21, B30, C34 and C39 that deletes a test; the exit-code
changes of C44; the stderr warnings and opt-in flags of C49; the configured
GitHub Enterprise host of C7; the context C44 adds to error texts (error
texts a caller sees are frozen).

### Phase 3, round 3: the recommendations of round 2

Round 2 reviewed `0d9aead`; `REVIEWS.md` holds the three reviews under
"Round 2". Their items are named here by round, reviewer and number: 2A1 is
item 1 of reviewer A in round 2. Every item is implemented, or refused for a
reason recorded in `REVIEWS.md` when the round closes.

The round runs in five batches. The first fixes what the reviewers found
wrong in what the code does, in five packages on disjoint files; fixes go
first so that the structural packages move code that is already right. The
second removes the layers and the ports that have no variation and no test
boundary, in the SDK, the CLI with its root, and the use cases; the CLI is
two packages of one agent, its ports and root first, then serve and the
signals, because both edit the same files. The third
divides the git adapter's two catch-all types by port family and joins its
repeated mechanics, alone, because it moves the adapter's files. The fourth
takes the code only tests reach out of production and puts tests beside the
packages the adapter was split into. The fifth is the sweeps that may touch
every file: the plain form where a micro-optimisation buys nothing a
benchmark of the gate can see, the comments, the length of functions with
the lint limits, and the contributor documentation.

| Package | Items | Files | After |
| --- | --- | --- | --- |
| R3-1 write path | 2C1 (a transaction file is never replaced), 2C3 (a write committed with unknown durability keeps its result and its class up to the CLI and the SDK), 2C10 (work every write repeats), 2C16 (the ownership check of a ref lock, at the rename), 2C17 (a merge verifies what it copies), 2A24, 2B15 (`PlatformOps`), 2A30 (signing under the handle, the lock error a compaction swallows), 2C27 (the clock of the commit), 2C28 (errors of the pack code) | `internal/infra/gitrepo/tx_store.go`, `packcompact.go`, `objstore`, `internal/infra/packread`, the write services of `internal/app/doc`, `WriteThenSync`, the class and the match of the new sentinel in the CLI and the SDK | round 2 |
| R3-2 index and sidecar | 2C4 (`query explain` runs one statement, read-only), 2C8 (a history index after the SDK's own replay), 2C20 (index sync edges), 2A15, 2B6 (`ReadDoc`), 2C32 (regular expressions at start-up), 2C27 (the clock of the violations), 2A27, 2C33 (telemetry: the server's goroutine, the audit log's loss window) | `internal/infra/sqliteindex`, `internal/app/index`, `internal/app/query`, `pkg/ledgerdbsdk/index.go`, `internal/infra/telemetry` | round 2 |
| R3-3 sync and origin | 2A10, 2C6 (directory-flush errors), 2C22 (sync), 2C28 (bounded capture of git's output), 2A30 (the clone's cleanup error) | `internal/infra/gitrepo/sync*.go`, `clone.go`, `fetch.go`, `remote.go`, `gitrepo/remote`, `internal/app/remote` but `WriteThenSync` | round 2 |
| R3-4 files, backup and restore | 2C18 (the atomic writers), 2C19 (backup and restore), 2A18 (`invalidf`), 2A11 (contexts that are accepted and ignored), 2C24 (`migrate apply` and `db.yaml`), 2C28 (truncate's stray branch, a failed init), 2A30 (truncate's dates), 2B7, 2A25 (`probe`), 2B8 (`OverwriteFilesAtomic`), 2C32 (migrate's regular expression) | `internal/platform`, `internal/infra/backupfile`, `internal/app/dr`, `internal/app/migrate`, `internal/infra/filesystem`, `internal/app/truncate`, `internal/infra/gitrepo/truncate.go`, `bundle.go`, `store.go`, `collection.go`, `manifest.go`, `persist.go` | round 2 |
| R3-5 read path and handle | 2C9 (a read decodes one entry, not every tree), 2C7 (the handle: a wait that ends with its context, released around git, bounded), 2C28 (one class for a head that names a missing file; a head is a plain name), 2A9, 2C23 (`diff`), 2B7 (`readStateBatch`), 2C5 (the lock a maintenance child inherits), 2C32 (the orphan table), 2C22 (the listing of a changed commit) | `internal/infra/gitrepo/tx_read.go`, `repocache.go`, `runtime.go`, `stream_list.go`, `index_source.go`, `state_walk.go`, `stats.go`, `gc.go`, `maintenance.go`, `doctor.go`, `gitrepo/gitexec`, `gitrepo/maint`, `internal/app/stats` | round 2 |
| R3-6 SDK | 2A7, 2B15 (the root holds no behaviour; idle pack files close), 2C25 (edges), 2C34 (its tests) | `pkg/ledgerdbsdk` | R3-1, R3-2, R3-5 |
| R3-7a CLI ports and the root | 2A2, 2B3, 2C13 (no port without a second implementation or a fake; no use case and no root method that only forwards), 2A17 (the environment of an invocation), 2A19 (every sentinel classed on purpose; the CLI prints its own structs), 2A21, 2C27 (the process as a named field, the logger handed over), 2A28 (the `Index` family), 2A20 (the due policy built in the root, one clock), 2A8 (the marks), 2A26 (the group constructors, one manifest struct), 2B13 (package comments in `doc.go`) | `internal/cli` but `cmd_schema_scaffold.go`, `internal/wire`, `pkg/ledgerdb`, `cmd`, and the forwarding use cases themselves: `app/query` explain, `maintenance.GCService`, `repo.StatusService`, the forwarder of `app/remote`, `Workspace.Abs` | R3-1 to R3-5 |
| R3-7b serve and signals | 2A11, 2B2, 2C5 (signals in the commands that run long), 2C11 (serve keeps its sidecar open), 2A22, 2B16 (the write-through policy as a value of the index use case), 2C21 (the pipelined stop, a panic, the write-through after a failed command, the close error), 2A23 (serve in files), 2A30 (the reader goroutine) | `internal/cli/cmd_serve.go` and the files it is split into, the `RunE` of the long commands, `execute.go`, a new file of `internal/app/index` | R3-7a, by the same agent; the signal handler is written and held back: its cost is the owner's to accept, and R3-9b first closes the lock a cancelled git leaves |
| R3-8 use cases | 2A5, 2B4 (one maintenance port), 2B5 (`chain.Source`), 2A6 (the hasher port, the codecs bag), 2A16 (the path re-checked), 2A20, 2C27 (one clock, one sleeper, the rules of the architecture test), 2A22 (rules in their ring: the snapshot options, the scaffold), 2A30 (results beside errors), 2B7 (`advise`), 2A23, 2B13 (one layout), 2A4 (one backoff), 2C1 (a put stamps later than the head, as a patch does), 2C28 (the class of a head that names no file, in the domain) | `internal/app` but the files R3-7a deletes, `internal/domain`, `internal/archtest`, `internal/infra/txv3`, `internal/infra/hash`, `internal/cli/cmd_schema_scaffold.go` | R3-1 to R3-5 |
| R3-9a git adapter structure | 2A3 (`Store` and `Runtime` by port family), 2A4 (the first-parent walk, the commit identity, the lock-then-handle, the store's backoff, one scan of `objects/pack`, one encoding of durability), 2A6 (stats decodes in its use case), 2C31 (the manifest parser as a table), 2A2, 2C13 (the adapter's forwarders), files by concern | `internal/infra/gitrepo`, `internal/wire/core`, `internal/app/stats` | R3-6, R3-7, R3-8 |
| R3-9b git adapter fixes | 2C28 (the write and the sync read a head through the one function the reads use), 2C7 (every caller takes the handle with its context), 2A30 (signing outside the handle, behind a writers' lock; the fetch returns what moved), 2A24 (the origin holds values), 2A22 (the clone as a plain port; git's name rules), 2C32 (the format sampled once), 2A16 (the blank path refused by the bound value), and a git that outlives its cancelled context keeps the lock it inherited | the same, with `internal/app/repo`, `internal/domain/names.go` and `refs.go`, and the constructors of `internal/app` that lose the path | R3-9a, by the same agent |
| R3-10 no production code for tests | 2A1, 2B1, 2C14: accessors to `export_test.go`, cross-package needs to `internal/testutil`, hooks to the boundaries that exist; a lint pass without tests for `unused` and `unparam` | every package | R3-9 |
| R3-12 tests and the gate | 2A12, 2B17, 2C15 (tests beside the split packages, their exports gone), 2A13 (shims, shared fixtures, one runner), 2B18, 2C34 (fuzz targets, the gate's thresholds and what it compares), 2A29, 2B19 | `*_test.go`, `bench`, `tools`, `scripts`, CI | R3-10 |
| R3-11 plain forms | 2A8, 2B9, 2C30 | the sites the three items list | R3-12 |
| R3-13 comments, limits, documentation | 2A14, 2B11, 2B12, 2C29 (comments), 2A25, 2B8, 2C31 (function length; the lint limits lowered), 2A26, 2B10 (single-use helpers), 2B14 (contributor documentation, the Makefile) | every file | R3-11 |

Refused, as in round 1: every part of 2A1 and 2A13 that deletes a test or an
assertion (tests are never deleted; code a test pins moves to
`export_test.go` or `internal/testutil` instead). For the owner, because the
behaviour is pinned or costs time: 2C2 (a merge flushed before its sources
go), the unpack limit of 2C6, the flushes of a restore in 2C19, the flush of
an unchanged file in 2C18, 2C12 and 2C26 (pinned results a reviewer believes
wrong), the exit code of `repl --script` in 2A30, the byte-for-byte scrape of
2A27 and 2C33.

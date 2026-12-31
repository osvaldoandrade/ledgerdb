# Reviews of the refactor

Each round of the refactor ends with three independent reviews of one commit
(docs/refactor/PLAN.md, phase 3). Each reviewer is a new agent, reads only a
plain export of that commit (no git history and no copy of this file), knows
nothing of the other reviewers or of earlier rounds, and judges the whole
codebase against the code standard of the plan, with one emphasis:

- A: architecture, SOLID and boundaries;
- B: readability, compactness, comments and complexities;
- C: correctness, data integrity, concurrency, errors, tests and performance.

Every reviewer returns a score from 0 to 10, sub-scores and recommendations
with severity, location, problem and fix. Their texts are recorded below as
they were returned. Every recommendation is implemented in the next round,
unless it would break an invariant of the plan, the code standard or another
recommendation; each refusal is recorded with its reason under the round's
decisions.

## Round 1

- Commit: `4d4ee12` (4d4ee12 fix(benchgate): the help of -ignore says what the flag does)
- Date: 2026-12-25

### Gate

```
== gofmt -l . -> exit 0, 0 file(s) listed
== go vet ./... -> exit 0

== go build ./... -> exit 0

== go test -race ./... -> exit 0
ok  	github.com/osvaldoandrade/ledgerdb/internal/tools/clidoc	3.158s
?   	github.com/osvaldoandrade/ledgerdb/internal/wire	[no test files]
?   	github.com/osvaldoandrade/ledgerdb/internal/wire/core	[no test files]
ok  	github.com/osvaldoandrade/ledgerdb/pkg/ledgerdb	3.775s
ok  	github.com/osvaldoandrade/ledgerdb/pkg/ledgerdbsdk	23.395s
?   	github.com/osvaldoandrade/ledgerdb/tests/sdk_example	[no test files]
== golangci-lint run ./... (the repository's linter, with staticcheck) -> exit 0
0 issues.
== commit 4d4ee12 (refactor/clean-arch)
GATE: GREEN
```

`go test -race ./...`:

```
ok  	github.com/osvaldoandrade/ledgerdb/bench	1.614s [no tests to run]
?   	github.com/osvaldoandrade/ledgerdb/bench/scale	[no test files]
?   	github.com/osvaldoandrade/ledgerdb/cmd/ledgerdb	[no test files]
ok  	github.com/osvaldoandrade/ledgerdb/internal/app/chain	2.174s
ok  	github.com/osvaldoandrade/ledgerdb/internal/app/collection	2.265s
ok  	github.com/osvaldoandrade/ledgerdb/internal/app/doc	2.877s
ok  	github.com/osvaldoandrade/ledgerdb/internal/app/doctor	3.799s
ok  	github.com/osvaldoandrade/ledgerdb/internal/app/dr	13.546s
ok  	github.com/osvaldoandrade/ledgerdb/internal/app/index	3.439s
ok  	github.com/osvaldoandrade/ledgerdb/internal/app/inspect	3.177s
ok  	github.com/osvaldoandrade/ledgerdb/internal/app/integrity	6.174s
ok  	github.com/osvaldoandrade/ledgerdb/internal/app/maintenance	4.055s
ok  	github.com/osvaldoandrade/ledgerdb/internal/app/migrate	4.569s
ok  	github.com/osvaldoandrade/ledgerdb/internal/app/paths	2.971s
ok  	github.com/osvaldoandrade/ledgerdb/internal/app/repo	3.932s
ok  	github.com/osvaldoandrade/ledgerdb/internal/app/stats	2.672s
ok  	github.com/osvaldoandrade/ledgerdb/internal/archtest	3.172s
ok  	github.com/osvaldoandrade/ledgerdb/internal/buildinfo	3.083s
ok  	github.com/osvaldoandrade/ledgerdb/internal/cli	112.901s
ok  	github.com/osvaldoandrade/ledgerdb/internal/domain	2.806s
?   	github.com/osvaldoandrade/ledgerdb/internal/infra	[no test files]
ok  	github.com/osvaldoandrade/ledgerdb/internal/infra/backupfile	6.077s
ok  	github.com/osvaldoandrade/ledgerdb/internal/infra/canonicaljson	11.836s
ok  	github.com/osvaldoandrade/ledgerdb/internal/infra/filesystem	2.830s
ok  	github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo	596.697s
ok  	github.com/osvaldoandrade/ledgerdb/internal/infra/hash	3.327s
ok  	github.com/osvaldoandrade/ledgerdb/internal/infra/ident	3.591s
ok  	github.com/osvaldoandrade/ledgerdb/internal/infra/jsonpatch	3.369s
ok  	github.com/osvaldoandrade/ledgerdb/internal/infra/packread	41.191s
ok  	github.com/osvaldoandrade/ledgerdb/internal/infra/schema	2.474s
ok  	github.com/osvaldoandrade/ledgerdb/internal/infra/sqliteindex	10.694s
ok  	github.com/osvaldoandrade/ledgerdb/internal/infra/sqlitemaint	3.502s
ok  	github.com/osvaldoandrade/ledgerdb/internal/infra/telemetry	5.439s
ok  	github.com/osvaldoandrade/ledgerdb/internal/infra/txv3	3.058s
ok  	github.com/osvaldoandrade/ledgerdb/internal/platform	3.494s
ok  	github.com/osvaldoandrade/ledgerdb/internal/testutil/apirender	2.644s
ok  	github.com/osvaldoandrade/ledgerdb/internal/thirdparty/jsonschema	2.687s
ok  	github.com/osvaldoandrade/ledgerdb/internal/tools/clidoc	3.158s
?   	github.com/osvaldoandrade/ledgerdb/internal/wire	[no test files]
?   	github.com/osvaldoandrade/ledgerdb/internal/wire/core	[no test files]
ok  	github.com/osvaldoandrade/ledgerdb/pkg/ledgerdb	3.775s
ok  	github.com/osvaldoandrade/ledgerdb/pkg/ledgerdbsdk	23.395s
?   	github.com/osvaldoandrade/ledgerdb/tests/sdk_example	[no test files]
```

`golangci-lint run ./...`:

```
0 issues.
```

### Scores

| Reviewer | Emphasis | Score | Quality | Structure | Organization | Readability | Compactness | Comments | Tests |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| A | architecture, SOLID, boundaries | 7.4 | 7.5 | 7.0 | 7.0 | 7.5 | 6.5 | 8.0 | 8.0 |
| B | readability, compactness, comments | 6.9 | 7.0 | 6.5 | 7.0 | 7.5 | 6.0 | 7.0 | 7.0 |
| C | correctness, data, concurrency, tests | 6.5 | 6.0 | 7.0 | 7.5 | 7.5 | 6.5 | 7.0 | 7.0 |

### Reviewer A

1. **Score**: 7.4

2. **Sub-scores**
   - quality: 7.5
   - structure: 7.0
   - organization: 7.0
   - readability: 7.5
   - compactness: 6.5
   - comments: 8.0
   - tests: 8.0

3. **Recommendations**

1. **Synchronization is a use case, but it lives inside the git adapter, and the drivers call the adapter directly**
   - severity: high
   - location: `internal/infra/gitrepo/sync_integrate.go:230-254`, `internal/infra/gitrepo/sync_resolve.go:30-117,197-207`, `internal/wire/core/repo.go:33-35` (used by `pkg/ledgerdbsdk/sync.go:90-96` and `internal/wire/remote.go:21-46`)
   - problem: The git adapter decides the conflict policy (fail, theirs, ours), detects conflicts document by document, and builds resolution transactions: it picks the operation, chains `ParentHash` outside amend mode and picks a timestamp. It hard-wires other adapters to do so: `ident.NewULIDGenerator()` at :31, `txv3.Encode` at :132 and `time.Now` at :200. These are business rules, about 2.3k lines of `sync*.go`. `app/doc` already applies the same transaction rule through ports (`internal/app/doc/service.go:130-140`), so the rule exists twice and the sync copy cannot be tested with a fake clock or fake ids. No use case owns sync. As a result `wire.Process.Fetch/Sync/Push` only forward calls, and the SDK reaches the adapter through the exported field `core.Repo.Store`. (earns back: structure, quality)
   - fix: Create `internal/app/remote`. Declare a small port for the git mechanics: fetch remote main, relate histories, list changed units, replay a commit, write a tree or commit, compare-and-swap main, save the conflicts ref. `gitrepo` implements it. Move policy dispatch, conflict detection and the transaction construction of `keepLocalDoc` into the use case, reusing doc's Encoder, Hasher, Clock and IDGenerator ports. Build it in `core` (`Repo.RemoteService`), make `cli.Remote` and the SDK call it, and unexport `core.Repo.Store`.

2. **Auto-sync, the watch loop and index-sync policy are written twice, in the CLI and in the SDK**
   - severity: medium
   - location: `internal/cli/autosync.go:26-43` vs `pkg/ledgerdbsdk/doc.go:307-323`; `internal/app/index/watch.go:85-182` vs `pkg/ledgerdbsdk/index.go:455-576`; `internal/cli/cmd_index.go:84,407-409` vs `pkg/ledgerdbsdk/index.go:384,578-580`
   - problem: Several algorithms exist in both a driving adapter and a composition root:
     - fetch, then write, then `Sync{PushFirst}`;
     - the backoff, jitter and cancellation loop (`indexapp.WatchLoop` vs `runWatchLoop` and `retryDelay`);
     - `hasIndexChanges`, byte for byte;
     - the rule "amend mode allows a reset".

     They will drift apart. (earns back: structure, compactness)
   - fix: Add `func (r SyncResult) Changed() bool` to `indexapp`. Run `indexapp.WatchLoop` on the SDK's goroutine with `MaxBackoff: watchMaxBackoff`, `OnResult`/`OnError` calling `offer`, and delete `runWatchLoop` and `retryDelay`. Put `WithAutoSync(ctx, repoPath, write)` in the remote use case of item 1. Derive `AllowReset` from the history mode in one `indexapp` helper.

3. **The SDK hard-codes the sidecar's row schema and builds index sync differently from the CLI**
   - severity: medium
   - location: `pkg/ledgerdbsdk/index.go:290-314` vs `internal/infra/sqliteindex/store.go:1037-1066`; `internal/wire/core/repo.go:109-118` vs `internal/wire/index.go:31`; `pkg/ledgerdbsdk/index.go:37-40`
   - problem: Adapter knowledge sits in a composition root: the column list, and NULL handling that differs (the SDK reads a NULL `schema_version` as "", the adapter fails on it). SDK syncs never set an `IndexSpecReader`, so they never create the declared secondary indexes and never refresh unique violations. Yet `IndexSyncResult.UniqueViolations` is documented as the current count; for SDK users it only shows whatever an earlier CLI sync recorded. This is likely a bug. (earns back: structure, quality)
   - fix: Add a read-only `(*sqliteindex.Store).Doc(ctx, collection, docID) (indexapp.DocRecord, bool, error)` and call it from `GetIndexed`. Then drop `core.SidecarTable`. Call `WithIndexSpecReader(r.Store)` inside `core.Repo.IndexSyncService`, so both roots build the same sync. If the SDK behaviour is deliberate, document it and correct the `UniqueViolations` doc.

4. **Mutable process-global state**
   - severity: medium
   - location: `pkg/ledgerdbsdk/client.go:52,117,188`; `internal/platform/logger.go:59` (called per invocation from `internal/cli/helpers.go:57`); `internal/cli/cmd_serve.go:304-316`
   - problem: This breaks the "no mutable global state" rule in three places:
     - The SDK keeps a package-level `process`. Every `New` turns background compaction on for every client of the process, even when `New` then fails, and `Close` waits for the compactions of all clients.
     - `slog.SetDefault` runs on every invocation, REPL line and serve request.
     - serve reassigns `os.Stdout` and `os.Stdin`.

     Clients and requests influence each other. (earns back: quality)
   - fix: SDK: add an explicit `Runtime` type (`NewRuntime()`, `(*Runtime).New(cfg)`, `Close()`). Keep `New` and `Open` on a default runtime created lazily with `sync.OnceValue`, and switch background compaction on once, when the runtime is created. CLI: install the default logger once, in `pkg/ledgerdb.Execute`, and pass loggers explicitly. Remove the stream swap, since every invocation already carries explicit streams. Add a test that fails if a serve-supported command writes to `os.Stdout`.

5. **The repository path is threaded through every use case and port, and resolving it does I/O inside the use-case ring**
   - severity: medium
   - location: `internal/app/paths/path.go:31-41` (called e.g. from `internal/app/doc/service.go:61` and `internal/app/maintenance/run_service.go:232`); `internal/app/collection/service.go:71`; `internal/infra/gitrepo/repocache.go:549-559`; `internal/cli/cmd_serve.go:610-614`; `internal/app/dr/ports.go:126-136`
   - problem: A filesystem path, relative to the process's working directory, appears in every port signature (272 occurrences in `internal/app`). `filepath.Abs` calls getcwd from the use-case ring, which the archtest cannot see. `dr` routes the same operation through a `Workspace.Abs` port, which is inconsistent. The path is normalized again in 7 or more places: the repo cache, the repo lock, maintenance, push, the manifest code and serve. (earns back: structure)
   - fix: Resolve the path once, in the CLI pre-run and serve request and in the SDK's `New`. Bind it: `core.Process.Repo(absPath, opts)` returns a store scoped to one repository. Use cases are already built per command or client, so they can drop the `repoPath` parameter. Remove `internal/app/paths`, and add an AST rule to the archtest that bans `filepath.Abs` in `internal/app`.

6. **`gitrepo` is a 12.9k-line, 47-file package with duplicated mechanisms inside it**
   - severity: medium
   - location:
     - two tree editors: `internal/infra/gitrepo/tree_edit.go:17-60` vs `internal/infra/gitrepo/sync_tree.go:425-548`;
     - the tx file name and tx hash written twice: `tx_store.go:759-770` vs `sync_resolve.go:141-144` and `sync_tree.go:205-206`;
     - three atomic writers: `collection.go:111-143` (no directory flush), `maintenance.go:490-520`, `manifest.go:310-345`;
     - a second `syncDir`: `refupdate.go:417` vs `internal/infra/backupfile/backup.go:327`;
     - stats decoding outside the Decoder port: `stats.go:438-453` vs `internal/app/stats/service.go:200`
   - problem: One namespace holds the document store, the pack and ref storage engine, the remote protocol, sync, maintenance and DR. `Store` has 38 exported methods serving ten use-case packages. Rules of the on-disk format that must stay byte-identical are implemented two or three times. (earns back: organization, compactness)
   - fix: Keep one of each:
     - one tree editor (set and remove, plus a flag for replacing a file with a directory);
     - one `txFileName`;
     - one `domain.TxHash(data)`, used by `infra/hash`, `hashBytes` and `sync_tree`;
     - one `writeFileAtomic(path, data, perm)`, where `perm` keeps the pinned 0644 and 0600 modes.

     Then split along `Runtime`: `objstore` (packwrite, packcompact, durability, refupdate, repolock, fsretry), `remote` (clone, fetch, push, auth) and `maint` (maintenance, gc, doctor, stats).

7. **`init` and `migrate apply` write db.yaml non-atomically, although an atomic writer exists**
   - severity: medium
   - location: `internal/infra/gitrepo/store.go:146-172` (used by `internal/app/migrate/service.go:205` and `internal/app/repo/init_service.go:78`) vs `internal/infra/gitrepo/manifest.go:292-332`
   - problem: `Store.WriteManifest` writes the file in place, and its own comment admits a crash can leave it torn. A crash during `migrate apply` can therefore corrupt the manifest of an existing repository. Readers in other processes can see a partial file, and every command fails on it. The atomic writer produces the same bytes, so nothing pinned would change. (earns back: quality)
   - fix: Implement `Store.WriteManifest` as the ctx check followed by `WriteManifestFile(path, manifest, true)`, and delete the in-place write.

8. **The git binary has no single adapter: 8 call sites, 6 environment policies, and only maintenance strips `GIT_DIR` and its kin**
   - severity: medium
   - location: `internal/infra/gitrepo/maintenance.go:711-738` (the only guard); `bundle.go:48,128-130`; `stats.go:110`; `tx_store.go:713-731`; `push.go:403-425`
   - problem: The code itself says these variables "would point git at another repository" (`maintenance.go:711-713`). Yet backup's `bundle create --all`, restore's `fetch refs/*:refs/*`, `count-objects`, truncate and signed `commit-tree` all inherit them. With an absolute `GIT_DIR` exported, backup bundles another repository and restore fetches into it. With a relative one, as git hooks set it, those commands fail. go-git ignores these variables while the git binary obeys them, so the in-process and the shelled-out operations can work on different repositories. `tx_store.go:727-731` also re-implements `gitFailure`. (earns back: quality, compactness)
   - fix: Add one `gitCmd(ctx, repoPath, opts, args...)` that always passes `-C <abs> --git-dir=<gitdir>`, strips `gitEnvRedirects` and sets `GIT_TERMINAL_PROMPT=0`. Per-call extras (commit identity, ref format, askpass) come from an options table. It captures stdout and stderr and returns `gitFailure` errors. Route all 8 call sites through it.

9. **Context is dropped on I/O, and the CLI composition root never cancels**
   - severity: medium
   - location: `internal/cli/execute.go:57-59` (signals are handled only at `internal/cli/cmd_index.go:215` and in serve); `internal/infra/sqliteindex/store.go:88-131` (with `internal/wire/core/sidecar.go:19-21` and `pkg/ledgerdbsdk/index.go:82`); `internal/app/migrate/service.go:65-72,254` → `internal/infra/gitrepo/manifest.go:187-194`
   - problem: SIGINT and SIGTERM kill one-shot commands outright. The cancellation paths the use cases implement therefore never run for them: the interrupted-run record of maintenance, and `exec.CommandContext` killing git children. A supervisor's SIGTERM leaves git children running after the lock is released. Sidecar schema migrations and manifest format detection cannot be cancelled. The justifying comments are wrong:
     - "a frozen signature" refers to an internal package;
     - "its callers, the CLI start-up … have none" is stale: the start-up goes through `ResolveManifest(ctx)` (`internal/wire/repository.go:24-27`);
     - `migrate.load` has a ctx that its port drops.

     (earns back: quality, comments)
   - fix: In `pkg/ledgerdb.Execute`, call `signal.NotifyContext(..., os.Interrupt, syscall.SIGTERM)` and pass the context to a new `cli.ExecuteContext`. Drop the per-command `NotifyContext`. Keep today's exit codes: map a signal-cancelled run to 130 or 143, and to 0 for index watch, as pinned. Add `ctx` to `sqliteindex.OpenWithOptions`, `core.OpenSidecar`, `cli.Index.IndexSync`, `ManifestStore.LoadManifest` and `Runtime.LoadManifest`, and fix the comments.

10. **History mode is configured twice and enforced on both sides of the port**
    - severity: medium
    - location: `internal/infra/gitrepo/store.go:42-47`, `internal/infra/gitrepo/tx_store.go:229,343,606`; `internal/app/doc/service.go:136`; `internal/wire/process.go:93-99` with `internal/wire/documents.go:22-24`
    - problem: There are two sources of truth: the mode is passed to the use case and, separately, in `StoreOptions`. The adapter re-checks the parent link that the use case built (`tx_store.go:343`). A root that passed different values would make every append write fail with `ErrHeadChanged`. The interchangeable policy is scattered as if-branches in about 12 places. (earns back: structure)
    - fix: Let the use case own the policy. Carry the mode (or `Amend bool`) in `doc.TxWrite`, and derive the file name, parent commit and parent check from it in the store. Remove `StoreOptions.HistoryMode`; sync gets the mode from its use case after item 1. Optionally add methods on `domain.HistoryMode` (`Parent(head)`, `TxFileName(tx)`) to replace the branches.

11. **Use-case APIs are shaped by CLI flags, and a driven port is handed to the driver**
    - severity: medium
    - location: `internal/app/collection/service.go:58-91,114`; `internal/app/migrate/service.go:88-92,303`; `internal/cli/deps.go:123` with `internal/cli/cmd_collection.go:56,68`
    - problem: `Apply` takes a schema path and reads the file. migrate therefore writes each in-memory schema to a temporary file (`WithSchemaFile`) only so that `Apply` can read it back. `SetSchemaEnforcement` takes a `PolicyStore` argument, so the CLI receives the git adapter from `Collections` and passes it back in. That inverts the boundary. (earns back: structure)
    - fix: Change the signature to `Apply(ctx, repoPath, collection string, schema []byte, indexes)`. The CLI reads `--schema`, keeping the order of checks so `ErrSchemaPathRequired` still comes before the repository path. migrate passes `payload.Schema` directly. Delete `MigrationFiles.WithSchemaFile` and `collection.SchemaSource`. Add a `collection.PolicyService` built with its `PolicyStore` in the composition root, and return it from `Collections`.

12. **Optional capabilities are discovered by type assertion, and some fallback code is reached only by fakes**
    - severity: low
    - location: `internal/app/integrity/verify_service.go:228-304`; `internal/app/doc/log_service.go:125`, `internal/app/doc/chain.go:48`; `internal/app/dr/restore.go:262`
    - problem: The declared ports do not state what production requires; `gitrepo.Store` implements every capability. Tests with plain fakes therefore run a different algorithm from production. `eachStream` and `statePathOf` exist only for such fakes, and `eachStream` ignores `ScanOptions.Since`. (earns back: structure, comments)
    - fix: Embed `StreamScanner` in integrity's port, `ForgetRepo` in `BundleRestorer`, and `StreamWalker` in `doc.ReadStore`. Delete `eachStream`, `headTxReader` and `statePathOf`. Give the fakes those methods (see item 18). doc keeps its full-load path, which correctness needs anyway.

13. **Long positional constructors, repeated codec wiring, mutators after construction, and nil-port checks production cannot reach**
    - severity: low
    - location: `internal/app/doc/patch_service.go:27` vs `internal/app/doc/revert_service.go:28`; `internal/wire/core/repo.go:65-97`; `internal/app/index/service.go:54,62,106-107`; `internal/app/maintenance/run_service.go:236-237`
    - problem:
      - Constructors take up to 11 parameters, and the write/read store order is swapped between `NewPatchService` and `NewRevertService`.
      - The same 7 codec values are listed per constructor in `core` and `wire`, and `wire/recovery.go:39` passes one store three times.
      - Services change after construction, in two styles: `With*` and `SetObserver`.
      - "missing dependencies" checks return untyped errors that production never produces, and tests pin them (`internal/app/doctor/characterization_test.go:806`).

      (earns back: compactness, readability, tests)
    - fix: Add a plain `Codecs{Canonicalizer, Encoder, Decoder, Patcher, Hasher, Clock, IDs}` struct, built once in `core`. Constructors take (stores, `Codecs`, layout, mode, an `Options` struct for optional ports). Delete the `With*`/`Set*` methods, the runtime nil checks and the tests that pin them.

14. **serve drives the CLI through its own text protocol and holds application policy**
    - severity: low
    - location: `internal/cli/cmd_serve.go:625-648, 667-694, 49-63` (contradicting the rationale at `internal/cli/root.go:231-233`)
    - problem:
      - `syncIndex` builds `index sync` argv with hard-coded flags and parses its JSON stdout and stderr, coupling serve to the CLI's output format.
      - The decision whether maintenance is due (growth threshold, backoff) is application policy living in the driver.
      - Lists of command names must be kept in step with the command tree by hand.

      (earns back: structure)
    - fix: Call `deps.Index.IndexSync` and `SyncService.Sync` with a `SyncOptions` literal. Move the due-decision into `app/maintenance` (`DuePolicy.Next(stats, now)`). Mark mutating and unsupported commands with cobra annotations set in their constructors, and read those in serve.

15. **Dead code justified as "exported" or "frozen" in internal packages**
    - severity: low
    - location: `internal/domain/hds.go:55-64`; `internal/infra/telemetry/audit.go:71-76` (with `internal/wire/index.go:63-65` and `internal/infra/telemetry/audit_characterization_test.go:259-271`); `internal/domain/manifest.go:16-18,27`
    - problem: No module outside this one can import an internal package, so no compatibility is at stake. `HDSPath` has no production caller, `FlushInterval` is accepted and ignored, and the `json` tag on `Manifest` is unused. Tests pin the dead code. (earns back: compactness, comments, tests)
    - fix: Delete them and their tests. Rewrite the "exported/frozen" rationales here and at `internal/infra/schema/document_validator.go:101-103` and `internal/infra/sqliteindex/store.go:88-89`.

16. **Presentation and duplicated vocabulary in the inner rings**
    - severity: low
    - location: `internal/app/doctor/service.go:95-96,397,499` (plus its `shortHash` at :362, duplicated at `internal/cli/cmd_steps.go:130`); `internal/domain/errors.go:145-148`; `internal/app/doc/errors.go:15,18,20` vs `internal/domain/tx.go:32-33` and `internal/app/collection/errors.go:16`
    - problem: The use cases and the domain embed CLI command hints ("run \`ledgerdb …\`"), which SDK users receive too. The same sentinel errors are declared two or three times with the same text. (earns back: structure, compactness)
    - fix: Give `doctor.Check` a `Remedy` code and render the hint from one table, producing identical strings in both the CLI and the SDK. Alias the duplicate sentinels to the domain's, which keeps the texts.

17. **Error causes are flattened with `%v`**
    - severity: low
    - location: `internal/infra/gitrepo/push.go:116,334`; `internal/infra/gitrepo/stream_list.go:181`; `internal/infra/packread/pack.go:98-282`
    - problem: The cause leaves the error chain, so `errors.Is(err, context.Canceled)` or `io.ErrUnexpectedEOF` fails behind `errPushRejected`, `errCorrupt` or `ErrBaseCommitNotFound`. (earns back: quality)
    - fix: Use `fmt.Errorf("%w: %w", sentinel, err)`, which produces the same text. Keep `%v` only where a test pins the flattened chain: the cursor decoders in `internal/app/doc/cursor.go:81,85` and `pkg/ledgerdbsdk/index.go:264,268`.

18. **Test suites overlap, and fakes are re-declared in every package**
    - severity: low
    - location: `internal/app/doc/cursor_test.go:58-93` vs `internal/app/doc/cursor_characterization_test.go:110-150`; fake clocks at `internal/app/doc/service_test.go:97`, `internal/app/maintenance/run_service_test.go:22`, `internal/app/dr/backup_test.go:40`; fake hashers at `internal/app/doc/service_test.go:87`, `internal/app/doc/log_service_test.go:19`, `internal/app/doc/revert_service_test.go:27`
    - problem: Characterization files are 31k of the 63.5k test lines and repeat unit-test cases. About 58 fake types are re-declared, with drifting semantics: there are three hashers in `app/doc` alone. `internal/wire` and `internal/wire/core` have no tests of their own. (earns back: tests)
    - fix: Merge unit and characterization tests per behaviour, keeping the characterization vectors. Add `internal/testutil/fakes` (clock, map hasher and codec, an in-memory stream store with the full ports) and use it everywhere. Add a test in `wire` that builds `Deps` and checks every family.

19. **Micro-optimizations and long functions cost readability**
    - severity: low
    - location: `internal/wire/process.go:36-55`; `internal/wire/core/repo.go:27-29` with `internal/wire/documents.go:16-17`; `internal/cli/errors.go:101-111`; `internal/cli/cmd_index.go:185-301`; `internal/infra/sqliteindex/store.go:383-463`; `internal/infra/gitrepo/tx_store.go:142-213`
    - problem:
      - Type conversions (`type Process core.Process` with `shared()`, `type manifestRepair gitrepo.Runtime`) save one allocation per process.
      - Pointer receivers force a local variable in every caller.
      - The error table stores `[]*error` addresses only to avoid an init function.
      - There are 49 functions of 50 lines or more.

      (earns back: readability, comments)
    - fix: Use plain structs that embed or hold `*core.Process` and `*gitrepo.Runtime`, value receivers on `core.Repo`, and an `[]error` table. Split `newIndexWatchCmd` (into building the observers and running the loop), `migrateSchema` (one function per schema step) and `putTx` (a `commitWithRetry`).

20. **`Client.OpenIndex` leaks a sidecar handle when called concurrently**
    - severity: low
    - location: `pkg/ledgerdbsdk/index.go:64-67,74-95` vs `pkg/ledgerdbsdk/client.go:19-21`
    - problem: Two concurrent first calls both open the sidecar. The second overwrites `indexStore`, and the first handle is never closed. This contradicts the package's promise that a Client is safe from any number of goroutines. (earns back: quality)
    - fix: After opening, under `mu`: if `c.indexStore != nil`, close the new store and return nil. Then drop the "Requires" caveat from the doc comment.

21. **Clock and naming conventions are inconsistent**
    - severity: low
    - location: `internal/infra/telemetry/audit.go:59` and `internal/cli/cmd_serve.go:216` vs `internal/app/doc/ports.go:55-57`; `internal/app/index/service.go:90`; `internal/infra/ident/ulid.go:70`; `internal/app/collection/service.go:67` vs `internal/app/doc/service.go:61` vs `internal/app/stats/service.go:74`
    - problem: The code has three clock styles: `Clock` interfaces, `func() time.Time` fields, and direct `time.Now` calls, one of them in a use case. A transaction's ULID takes its time from the wall clock while its timestamp comes from the injected Clock. The normalized repository path is named `absRepoPath`, `repo` or `abs` depending on the use case. (earns back: readability)
    - fix: Use one `Clock` interface everywhere: pass `platform.RealClock` to telemetry, serve and the ULID generator, and time the index sync through the port. Use one name for the normalized path.

22. **The composition roots contain adapter code**
    - severity: low
    - location: `internal/wire/repository.go:62-127`; `internal/wire/index.go:86-96`; `internal/wire/core/process.go:95-106`, `internal/wire/core/sidecar.go:8`
    - problem:
      - The roots translate adapter results into use-case types (`DetectFormat` turns `ErrFormatAmbiguous` into a value; `ManifestFile` problems become strings) and convert `PlanRow`s.
      - Type aliases re-export adapter types, so the SDK depends on the adapters without importing them.

      Roots should only construct and connect. (earns back: organization, structure)
    - fix: Let `gitrepo` implement `repoapp.ManifestRepairStore`. Define `PlanRow` in an `app` package used by both the CLI and `sqliteindex`. Remove the aliases once items 1 and 3 land.

23. **`app/doc` is a hub of shared types, and `app/dr` bundles truncate**
    - severity: low
    - location: `internal/app/doc/types.go:38-76` (used by `internal/app/maintenance/ports.go:41`, `internal/app/integrity/ports.go:31`, `internal/app/stats/ports.go:25`); `internal/app/dr/ports.go:78-112`
    - problem: Four use-case packages depend on the document use case only for the stored-transaction vocabulary: `TxBlob`, `TxWrite`, `PutResult`, `ErrDocNotFound`. In `dr`, the `Truncate*`-prefixed ports show a second use-case family living in the backup/restore package. (earns back: organization)
    - fix: Move `TxBlob`, `TxWrite` and `PutResult` to the domain (they are plain data) or to `app/chain`, and use `chain.ErrStreamNotFound` for a missing stream. Move truncate to `app/truncate`, with plain `Decoder`/`Hasher` port names.

### Reviewer B

1. **Score: 6.9 / 10**

   All mechanical checks are clean: `go build`, `go vet` and `gofmt -l` report nothing, and `golangci-lint run` reports 0 issues. All 37 test packages pass, and race-detector runs found no data race, including in `internal/infra/gitrepo` (497 s).

   Every package, type and function has a doc comment, and 291 of the 292 functions that loop carry a Time/Space line. The architecture test (`internal/archtest`) enforces that dependencies point inwards. What costs points:
   - The sync use case lives in the git adapter.
   - Use-case rules are copied into the CLI and the SDK.
   - Plumbing is duplicated widely, and the copies have already drifted into real bugs.
   - Comments often restate the code, and about 20 Time/Space lines are wrong.
   - The test suite is twice as large as it needs to be.

2. **Sub-scores**

| Area | Score |
|---|---|
| quality | 7.0 |
| structure | 6.5 |
| organization | 7.0 |
| readability | 7.5 |
| compactness | 6.0 |
| comments | 7.0 |
| tests | 7.0 |

3. **Recommendations**

1. **high — Sync, fetch and push have no use case; the git adapter holds the sync business rules.**
   - Location: `internal/infra/gitrepo/sync.go:121-167`, `sync_integrate.go:209-260`, `sync_resolve.go:70-118`; `internal/wire/remote.go:10-46` ("The remote operations have no use case"); `internal/cli/deps.go:172-186`; `pkg/ledgerdbsdk/doc.go:318`.
   - Problem:
     - A driven adapter holds the business rules: the retry passes and backoff, parsing and applying the conflict policy, push-first, and the "ours" resolution.
     - The "ours" resolution builds and chains a `domain.Transaction` itself, with its own ULID generator, `txv3.Encode` and sha256 parent hash.
     - The CLI and the SDK call `gitrepo.Store.Sync` directly.
     - These rules cannot be tested with fakes, and they bypass the Clock, IDGenerator, Encoder and Hasher ports the doc use case uses. They have already drifted (item 6).
   - Fix:
     - Add `internal/app/sync` with `Service.Sync(ctx, repo, opts)`. It owns the passes, backoff, policy and PushFirst, and builds resolution transactions through the existing ports.
     - Have gitrepo expose a narrow port: fetch main, relate histories, conflicting units, replay commit, write tx edits, compare-and-swap main, push main.
     - The `Remote` family of `Deps` and the SDK use the new service. The write-then-sync policy (item 7) moves there too.

2. **high — Git plumbing is duplicated across `internal/infra/gitrepo`, and the copies have drifted.**
   - Location:
     - git runners: `bundle.go:127-137`, `gc.go:28-30`, `maintenance.go:757-777`, `maintenance.go:846`, `push.go:394-439`, `stats.go:110-116`, `truncate.go:135-160`, `tx_store.go:693-743`.
     - HEAD resolution, six times: `tx_read.go:54-78`, `tx_read.go:259-292`, `tx_store.go:459-488`, `stream_list.go:408-434`, `stream_list.go:445-466`, `sync_tree.go:184-207`.
     - Two tree editors: `tree_edit.go:14-164` vs `sync_tree.go:423-593`. Two object writers: `tx_store.go:561-591` vs `sync_replay.go:275-326`.
     - Commit-tx walkers: `index_source.go:391-491` vs `stats.go:331-427`, plus seven copies of the blob read.
     - The read prologue, six times (`tx_read.go:39-52`, `tx_read.go:96-109`, `tx_read.go:175-192`, `tx_store.go:61-77`, `stream_list.go:40-55`, `stream_list.go:147-170`).
     - Backoffs: `sync.go:307-317` vs `tx_store.go:497-521`. Lock wrappers: `packcompact.go:309-343` vs `repolock.go:25-131`. Pack publication: `packwrite.go:198-233` vs `packcompact.go:416-442`. Stale-index retry, three times: `repocache.go:321-326`, `repocache.go:419-421`, `repocache.go:445-447`.
     - Torn-main check: `doctor.go:273-276` vs `tx_store.go:417-428`. Stream layout written twice: `sync_resolve.go:131-164` vs `tx_store.go:226-267`.
   - Problem: the copies already disagree:
     - NUL in a path is rejected at `tree_edit.go:106` but not at `sync_tree.go:465`.
     - A file in the way is replaced at `tree_edit.go:151-154` but is an error at `sync_tree.go:518-520`.
     - truncate checks the output of `git commit-tree` with `IsHash`; `commitTree` only checks that it is non-empty.
     - The error texts differ ("stream tx missing at" vs "tx missing at").
     - The environments differ (item 4).
   - Fix: one helper per job:
     - `runGit`, with a sanitized environment, `-C`/`--git-dir`, captured output and `gitFailure`.
     - `resolveHead`; `withMainTree`; `commitTxFiles` and `blobBytes`.
     - One tree editor with set and remove and an explicit file-in-the-way policy, writing through an `EncodedObjectStorer` wrapper that records what it wrote.
     - `jitterSleep`, `lockFile`, `publishPack`, `retryStale`, a shared stream-layout edit list, and `requireRepository` returning the git dir.

3. **medium — Background compaction misuses `sync.WaitGroup`.**
   - Location: `internal/infra/gitrepo/packcompact.go:258-264`, `packcompact.go:283-307`; caller `pkg/ledgerdbsdk/client.go:186-188`.
   - Problem:
     - `wg.Add(1)` can run from a count of zero while `WaitBackgroundCompaction` is in `wg.Wait()`. This happens when the SDK's `Client.Close` waits while another client writes, a case the doc calls safe.
     - That breaks the WaitGroup contract and can panic ("WaitGroup is reused before previous Wait has returned").
     - The comment "a compaction scheduled while it waits is waited for too" is false.
     - The registry is keyed by the raw `repoPath`, so two spellings of one repository start two goroutines.
   - Fix: replace the WaitGroup with a count and a `sync.Cond` under `rt.compactions`, so Wait loops until nothing runs. Key the registry by `repoCacheKey` or by the git dir.

4. **medium — Most git subprocesses inherit `GIT_DIR` and the other redirect variables.**
   - Location: `internal/infra/gitrepo/bundle.go:127-137` (gc, bundle create and verify, restore fetch), `gc.go:28-30`, `tx_store.go:713-722` (signed commit-tree), `truncate.go:141`, `stats.go:110`. The safe runner is `maintenance.go:719-777`.
   - Problem: only `runRepoGit` strips `GIT_DIR`, `GIT_OBJECT_DIRECTORY` and the rest. Run from a git hook, where these are set, gc, backup bundles, restores, signed commits and truncate act on another repository.
   - Fix: send every call through the single runner of item 2, using `maintenanceGitEnv`, an absolute `-C` and `--git-dir`.

5. **medium — SQLite open strings are inconsistent, and one is buggy.**
   - Location: `internal/infra/sqliteindex/explain.go:60`; `store.go:146-174`; `snapshot.go:17`, `snapshot.go:67-70`, `snapshot.go:145`; `internal/infra/sqlitemaint/sidecar.go:36`, `sidecar.go:140-161`.
   - Problem:
     - `"file:"+path+"?mode=ro"` is not escaped. A `?` or `#` in the path drops `mode=ro` and opens, or creates, a different file. This breaks the documented "nothing is created", and the resulting "no such table" is reported as `ErrInvalidSQL`, a user error.
     - There are four DSN builders and three busy-timeout constants.
     - sqlitemaint opens a plain path without `mode=rw`, so a sidecar deleted after `databaseExists` is created empty, against its own rule.
     - sqlitemaint is a separate package with no structural reason.
   - Fix: build every open with one `fileURI(abs, params)` (today's `snapshotURI`): `mode=ro` for explain and probes, `mode=rw` for maintenance. Keep one timeout constant, and fold sqlitemaint into sqliteindex.

6. **medium — "The next transaction of a stream" is built three times; the sync copy loses `SchemaVersion`.**
   - Location: `internal/app/doc/service.go:130-140` (`newTx`), `internal/app/maintenance/snapshot_service.go:220-251`, `internal/infra/gitrepo/sync_resolve.go:86-102`.
   - Problem: the rule (new id, clock time, parent only in append mode) is copied three times. The "ours" literal omits `SchemaVersion: local.tx.SchemaVersion`, so the sidecar records an empty schema version for every resolved document. No test pins this.
   - Fix: one pure constructor, for example `domain.NextTx(...)`, used by all three; set the field.

7. **medium — The CLI and the SDK duplicate use-case policies.**
   - Location:
     - Auto-sync: `internal/cli/autosync.go:26-43` vs `pkg/ledgerdbsdk/doc.go:306-322`.
     - Watch loop: `pkg/ledgerdbsdk/index.go:406-574` vs `internal/app/index/watch.go:12-182`. `hasIndexChanges`: `internal/cli/cmd_index.go:405-409` vs `pkg/ledgerdbsdk/index.go:576-580`.
     - Input rules: `cmd_index.go:70-75`, `cmd_index.go:199-206`, `cmd_integrity.go:66-71` vs `pkg/ledgerdbsdk/index.go:483-488`; `internal/app/index/errors.go:32-37` says "this package never does" return them.
     - Serve's idle-maintenance policy: `cmd_serve.go:650-694`.
     - Doctor consistency recomputed: `cmd_doctor.go:227-230` vs `internal/app/doctor/service.go:398`.
     - Serve's write-through re-enters the CLI with string arguments and parses its own JSON: `cmd_serve.go:625-648`.
   - Problem: each policy has two copies that must be kept in step by hand.
   - Fix:
     - The SDK runs `indexapp.WatchLoop` with `OnResult`/`OnError` doing `offer`.
     - Add `SyncResult.Changed()`.
     - Add `Validate()` on `WatchLoop`, `SyncOptions` and `VerifyOptions`, returning the existing sentinels.
     - Move write-then-sync into the sync use case, and the idle-maintenance policy into maintenanceapp.
     - Expose the consistency verdict on `doctorapp.Report`.
     - Give serve a typed `runIndexSync`.

8. **medium — The lazy and full read paths break their documented equivalence.**
   - Location: `internal/app/doc/log_service.go:86-93` (contract), `log_service.go:147-166` (`pageLazy`) vs `log_service.go:179-199` (`pageFull`); `revert_service.go:54-55`, `revert_service.go:143-170` vs `revert_service.go:182-199`.
   - Problem:
     - `pageLazy` resumes from the cursor's file and re-links only the anchor; it never checks that the anchor is still on the head chain.
     - `pageFull` returns `ErrInvalidCursor` in that case, as the doc promises.
     - Revert by id checks ambiguity only on the walked suffix.
     - Production always takes the lazy path. A fork confirmed both divergences with throwaway overlay tests.
   - Fix: record the head in the cursor, and resume lazily only when the head is unchanged or a walk from it links down to the anchor; otherwise use the full path. For revert by id, fall back to the full path.

9. **medium — Optional capabilities and nil-port branches serve only test fakes.**
   - Location: `internal/app/doc/ports.go:92-115`, `doc/chain.go:47-55`, `revert_service.go:123`, `log_service.go:125`, `chain/chain.go:101-103`; `internal/app/integrity/verify_service.go:94-117`, `verify_service.go:223-304`, `ports.go:17-32`, `ports.go:144-145`. Nil branches: `doctor/service.go:243-245`, `doctor/service.go:271-273`, `doctor/service.go:486-489`, `dr/backup.go:75-77`, `dr/truncate.go:112-113`, `doc/patch_service.go:96-98`, `doc/schema.go:24-29`, `collection/service.go:84-88`, `chain/rehydrate.go:152-154`, `index/service.go:106-108`, `maintenance/run_service.go:236-238`.
   - Problem:
     - `gitrepo.Store` always implements `StreamWalker`, `StreamScanner` and `RefStore`, and no composition root passes nil.
     - So `ErrWalkUnsupported`, `ErrIncrementalUnsupported`, `eachStream`, `headTxReader`, the `native` flag and the nil branches exist only for fakes.
     - Contracts become type assertions that fail at run time. This is abstraction without a real variation.
   - Fix: put `WalkStreamTxs` in `ReadStore`, and give `VerifyService` one port with `ScanStreams` and the ledger-ref methods. Delete the fallbacks and sentinels, and document the ports as Requires. Tests already reach the full path through `memStore.hide`.

10. **medium — Constructors take 7 to 11 positional ports.**
    - Location: `internal/wire/core/repo.go:66-97`; `internal/wire/maintenance.go:51-52`; `internal/app/maintenance/snapshot_service.go:91`; `internal/app/index/service.go:39-65`; `internal/app/doc/patch_service.go:27`, `patch_service.go:41`, `revert_service.go:28`, `revert_service.go:42`, `delete_service.go:22`, `doc/chain.go:99` (8 params); `internal/infra/gitrepo/tx_store.go:142` (4 results, 11 identical returns); `sync_integrate.go:173` (8 params).
    - Problem:
      - Call sites like `NewSnapshotService(store, store, store, …)` don't read.
      - `NewRevertService` takes `(readStore, writeStore)` while Patch and Delete take `(writeStore, readStore)`. A swap compiles, because one Store implements both.
      - Five setters in two styles mutate services after construction: three `WithSchemaValidator`, plus `SetObserver` and `WithIndexSpecReader`.
    - Fix: a `Ports` struct with named fields per service, including the validator, observer and spec reader. Add a `reader` struct mirroring `writer`. `putTx` returns `(putOutcome, error)`; an integration struct carries the replay state.

11. **medium — db.yaml and the collection files are written by different writers with different crash guarantees.**
    - Location: `internal/infra/gitrepo/store.go:147-172` (in place; used by `internal/app/repo/init_service.go:78` and `internal/app/migrate/service.go:205`) vs `manifest.go:292-359` (atomic); `collection.go:36-37`, `collection.go:123-143`; `maintenance.go:490-519`.
    - Problem: init and every migration step write db.yaml in place, so a crash can tear it and readers can see half a file, while repair writes it atomically. The atomic sequence is copied three times with different modes and directory flushes, and schema.json and indexes.json are written in place.
    - Fix: one `writeFileAtomic(path, data, mode)` for all five files; `Store.WriteManifest` calls it.

12. **medium — I/O without a context, justified by false compatibility claims.**
    - Location: `internal/infra/sqliteindex/store.go:88-93`, `store.go:117`; `internal/wire/core/sidecar.go:19`; `internal/wire/index.go:15-25`; `pkg/ledgerdbsdk/index.go:74-82`; `internal/infra/gitrepo/manifest.go:187-193`, `store.go:143-145`; `internal/app/migrate/service.go:63-71`.
    - Problem:
      - `OpenWithOptions` runs schema checks and migrations under `context.Background()` because "this signature is frozen", yet the package is internal.
      - `wire.IndexSync` and the SDK's `OpenIndex` drop the ctx they hold.
      - `Runtime.LoadManifest` says CLI start-up has no context, but `internal/cli/root.go:213` passes `cmd.Context()`.
      - migrate says `LoadManifest` "reads one small file", but without db.yaml it walks the document trees.
    - Fix: thread ctx through `OpenWithOptions`, `OpenSidecar` and `ManifestStore.LoadManifest`. Delete `Runtime.LoadManifest` and the false WHY comments.

13. **medium — Sync treats a collection named `DOC_*` as a single stream.**
    - Location: `internal/infra/gitrepo/sync_tree.go:356-366` vs `stream_list.go:281-284` vs `format_detect.go:353-357`.
    - Problem:
      - `diffDir` treats any `DOC_*` entry below `documents/` as a stream, even at collection level; listing treats entries right under `documents/` as collections.
      - `DOC_orders` is a valid name (`internal/domain/names.go:30-43`), so sync makes the whole collection one unit.
      - Edits to different documents then become a false conflict. "theirs" drops the local edits from main, and "ours" fails with "local stream is missing".
    - Fix: one stream-directory predicate, with the level rule, in domain, used by `diffDir`, the listing, `descend` and format detection.

14. **medium — The REPL runs commands through its own executor.**
    - Location: `internal/cli/cmd_repl.go:122-124`, `cmd_repl.go:145-158` vs `internal/cli/execute.go:99-170`.
    - Problem: errors are rendered with the REPL's `--json`, not the line's. doctor's warn or critical exit status prints as "Error (internal)". A fork confirmed both on the built binary; no test pins either.
    - Fix: run each line through `runInvocation`, so `exitCodeFor` renders the error, and delete the REPL's `writeCLIError` call.

15. **medium — SDK robustness.**
    - Location: `pkg/ledgerdbsdk/index.go:180`, `index.go:193`, `index.go:232` (`QueryPaginated`); `index.go:64-96` (`OpenIndex`); `errors.go:76-90`; `doc.go:313-322`; `index.go:235-241`.
    - Problem:
      - `make([]QueryRow, 0, limit)` with an unchecked `limit+1`: `math.MaxInt` panics with "makeslice: cap out of range", and `MaxInt32` reserves about 16 GiB. A fork confirmed this; one public call can crash the host process.
      - Two racing `OpenIndex` calls leak a handle, though the Client is documented as safe from any goroutine.
      - `SyncConflictError.Error` panics on a zero value (nil cause).
      - `withAutoSync` returns `PutResult{}` when the sync fails after a write that was committed.
      - `hasOrderBy` rejects `ORDER\n BY`.
    - Fix: preallocate at most `min(limit, 256)` and reject limits above a documented maximum or that overflow. Re-check under `mu` and close the losing handle. Add a nil guard. Return the result together with the sync error. Normalize whitespace before the check.

16. **medium — Organization of the largest packages.**
    - Location:
      - `internal/infra/gitrepo` (about 11.5K lines in 50 files): `push.go:441-587` holds the repository opener behind every handle, `push.go:339-439` the system-git runner.
      - `maintenance.go` holds package-wide helpers (`requireGitDir`, `writeFileAtomic`, `isHexString`, `gitFailure`); `Fetch` sits in `index_source.go` and `ReadMainHead` in `doctor.go`; read code lives in `tx_store.go:60`, `tx_store.go:459`, `tx_store.go:533`, `tx_store.go:749`, `tx_store.go:767`.
      - `internal/infra/sqliteindex/store.go` is 1232 lines with five concerns.
      - CLI helpers are spread over `helpers.go`, `cmd_steps.go`, `ui.go` and the 3-line `tree.go`.
      - App packages follow different file conventions (`internal/app/integrity/ports.go:118-232` holds types). `internal/app/paths` has 3 files for one function and `internal/app/inspect` 5 files for one method.
    - Problem: helpers sit in files named for something else, and each package lays out files differently.
    - Fix: add `gitexec.go`, `open.go`, `fsutil.go` and `maintenance_record.go`, and move `Fetch`, `ForgetRepo` and `ReadMainHead` to their own files. After item 1, give sync its own package. Split `store.go` into open, schema, tx, indexes and violations. In the CLI, use `output.go`, `args.go` and `spinner.go`. In app packages, `ports.go` holds interfaces only and `types.go` holds options, results and codes. Merge the files of the tiny packages.

17. **medium — Use cases depend on each other only for types, and some types are duplicated.**
    - Location: `internal/app/dr/ports.go:90` (imports doc only for `TxBlob`); `internal/app/doctor/ports.go:49-55` (imports maintenance for ObjectStats, Record, RunOK); `internal/app/integrity/ports.go:193-232` vs `internal/app/maintenance/types.go:51-57`; the stream reader declared four times (`doc/chain.go:14-19`, `dr/ports.go:72-103`, integrity's ReadStore, `maintenance/ports.go:28-34`); the detected format as three types (`internal/infra/gitrepo/format_detect.go:24`, repoapp's, doctorapp's) plus a shim at `internal/wire/repository.go:81-117`.
    - Problem: the `Issue` type and eight codes exist twice, with two lookup tables and two `newIssue` helpers, and `maintenance.IssueHeadRead` is never produced. Packages import whole use cases for one type.
    - Fix: move `TxBlob`, the stream-reader port and the chain source into package chain. Move ObjectStats, Record and RunOK into domain. Keep one Issue type and code table. Let gitrepo return the app types directly.

18. **medium — Comments that restate the code, or each other, and drift.**
    - Location:
      - Step narrations repeated by Guarantees/Errors: `internal/app/doc/service.go:20-31`, `internal/app/collection/indexes.go:111-147`, `internal/app/dr/restore.go:312-321`.
      - Errors lists that copy every `fmt.Errorf` prefix and already miss some: `internal/infra/sqliteindex/store.go:83-87`, `store.go:261-264`.
      - CLI writer comments that narrate each printed line, and constructors that restate `errorClasses`.
      - The same explanation in the package, type and function comments: `internal/infra/canonicaljson/canonicalizer.go:1-39`, `internal/infra/ident/ulid.go:1-67`.
      - Inline comments that repeat the doc comment: `internal/infra/gitrepo/refupdate.go:220`, `refupdate.go:251`, `refupdate.go:294`, `refupdate.go:328`; `repocache.go:589`; `stream_list.go:282`; `truncate.go:84`.
    - Problem: these are second copies of the code to keep in step, and they have already drifted.
    - Fix: keep purpose, contract (sentinels, wrapping, "order pinned by TestX"), concurrency and WHY. Replace error catalogues with "other errors name the failed step", and keep each fact in one place.

19. **medium — Comments that are wrong or stale.**
    - Location:
      - `internal/cli/cmd_sync.go:23-24`: "draws its own spinner", but it calls `spin`.
      - `internal/cli/execute.go:20-21`: says the CLI imports pflag; only a test does.
      - `internal/cli/deps.go:60-61`: members also run on the spinner's goroutine.
      - `internal/infra/gitrepo/durability_darwin.go:34-36`: says "before"; `refupdate.go:226-237` flushes after the ref moves.
      - `stats.go:314-315`, `stats.go:429-430`: a "txv3 decoder bundled in this package"; txv3 is its own package.
      - `gitrepo/doc.go:22-24`: the conflicts ref keeps the local tip, not the remote. `gitrepo/doc.go:59`: relaxed does not skip the flushes in sync.
      - `sync_replay.go:234-236` promises the author and message survive, but the signed path (`tx_store.go:680-723`) rewrites them.
      - `tx_store.go:30-37`: `casMaxRetries` counts attempts, and the wait bound is off by one.
      - `packcompact.go:258-264` (see item 3).
      - `refupdate.go:304`: only PutTx calls `ensureMainRefIntact`; sync and fetch read an empty main as absent.
      - `internal/app/paths/doc.go:4-7`.
      - History narration: `gitrepo/runtime.go:21`, `runtime.go:136-140`, `internal/wire/core/process.go:23`, `gitrepo/index_source.go:26-27`, `gitrepo/manifest.go:183-184`, `gitrepo/clone.go:85`.
      - Public godoc cites the temporary plan `docs/refactor/PLAN.md`: `pkg/ledgerdbsdk/client.go:7`, `internal/archtest/doc.go:3`.
    - Problem: a reader who trusts these comments is misled about behaviour, and the history notes will mean nothing once the refactor is over.
    - Fix: correct each one and state invariants in the present tense. For the replay, either keep the identity (`GIT_AUTHOR_*`/`GIT_COMMITTER_*`, message via `-F -`) or document the loss. Guard sync and fetch with `ensureMainRefIntact`.

20. **medium — Time/Space lines that are wrong or inconsistent.**
    - Location:
      - `internal/infra/gitrepo/packcompact.go:98`: `os.ReadDir` sorts, so O(e·log e).
      - `gitrepo/push.go:523`; `gitrepo/state_walk.go:20` vs `state_walk.go:51-54`.
      - `internal/infra/packread/reader.go:364`, `reader.go:393-395`: the `dropPack` cost is missing.
      - `internal/infra/backupfile/backup.go:128` vs `backup.go:187`; `internal/infra/sqliteindex/store.go:795`.
      - `gitrepo/sync_resolve.go:27`, `sync_resolve.go:68`; `sync_integrate.go:53`; `sync.go:116`, `sync.go:184`; `stream_list.go:36`, `stream_list.go:92`; `tx_store.go:603`.
      - `gitrepo/maintenance.go:634-635`: the comment says two 4-byte reads; the code reads 8 then 4, and the version is never checked.
      - `internal/app/index/service.go:82-85` (Space misses u, the transactions of one SQLite transaction); `internal/app/dr/restore.go:84-86`; `internal/app/chain/follow.go:96-97`; `internal/app/doc/chain.go:45-46` vs `doc/chain.go:176`.
      - `internal/tools/clidoc/render.go:396` is quadratic; `internal/cli/helpers.go:119` is garbled; `internal/cli/cmd_serve.go:156` has no line at all.
      - CLI constructors mix the cost of running with the cost of building.
    - Problem: about 20 of the roughly 300 cost lines mislead on performance, which the standard asks to state correctly.
    - Fix: correct each formula. Use one convention for constructors ("O(1) to build; see RunE"). State `acquireRepo`'s O(p·log p) once in `gitrepo/doc.go` and refer to it.

21. **low — Dead code and test-only exports, kept on a false "it is exported" premise.**
    - Location:
      - `internal/domain/hds.go:55-64` (`HDSPath`).
      - `internal/infra/telemetry/audit.go:71-76` (`FlushInterval`, with `internal/wire/index.go:63-65`).
      - `internal/infra/sqlitemaint/sidecar.go:34-49`, `sidecar.go:144-147` (`BusyTimeout`).
      - `internal/infra/telemetry/metrics.go:146-151` (`Registry`); `internal/infra/packread/reader.go:40` (`IsCorrupt`); `internal/infra/sqliteindex/store.go:71` (`Open`); `internal/cli/errors.go:239-246` (`ExitCode`).
      - `internal/cli/cmd_stats.go:199-205`: `HasRemote` is always true.
      - `internal/app/chain/follow.go:45`, `follow.go:102`, `follow.go:176-182` (`visited`).
      - `internal/infra/gitrepo/repocache.go:50`, `repocache.go:99` (`key`); `push.go:372-377`, `push.go:425`; `refupdate.go:375`; `durability.go:269-274`; `maintenance.go:813`, `maintenance.go:824-827`; `sync_history.go:235-237`; `sync_fetch.go:48-59`; `tx_store.go:676-678`; `push.go:545-587` (`hasEntry`).
      - `internal/cli/cmd_serve.go:553-574` (`argsWantJSON`).
      - `internal/app/migrate/service.go:115`, `service.go:123`.
      - JSON tags that no encoder reads: `internal/app/dr/types.go:101-226`, `internal/buildinfo/buildinfo.go:44-48`.
      - `pkg/ledgerdbsdk/client.go:129`.
      - Results discarded at `gitrepo/packcompact.go:296` and `gitrepo/tx_store.go:114`.
    - Problem: an exported name in `internal/` is not public API, and the tests that pin these names pin nothing a user sees.
    - Fix: delete them along with their pinning tests. Report compaction failures through an injected sink, or drop the results.

22. **low — Repeated statements and switch chains that want tables.**
    - Location: `internal/infra/sqliteindex/store.go:383-463` (`migrateSchema`, 81 lines of `ExecContext`; `Reset` at `store.go:310-318` already uses a table); `store.go:515-547`; `internal/infra/txv3/codec.go:157-185` (mirrored switches); status styling at `internal/cli/cmd_maintenance_run.go:219-229`, `internal/cli/helpers.go:31-44` and doctor's `paint`; `internal/app/doctor/service.go:41` (map), `internal/app/dr/archive.go:21` (slice).
    - Problem: repetition instead of data. `%-8s` is also applied after ANSI styling, which misaligns the columns on a terminal.
    - Fix: a `{what, stmt, fn}` step table and one `pragma_table_info` query; one pair table for the op mapping; one status-to-style table, padding before styling; arrays for read-only tables.

23. **low — Long functions and deep nesting.**
    - Location: `internal/cli/cmd_index.go:185-301` (117 lines); `internal/cli/root.go:65-196` (run detection, linear parent lookup, a panic); `internal/testutil/apirender/apirender.go:70-152` (nesting 6); `internal/infra/packread/pack.go:323-404` (nesting 5, two near-identical loops), `pack.go:154-230`; `internal/infra/packread/idx.go:409-422` vs `idx.go:213-228`; `internal/infra/gitrepo/tx_store.go:142-213`; `pkg/ledgerdbsdk/index.go:171-233`; `tools/benchgate/main.go:88-157`.
    - Problem: these do not read linearly at first pass.
    - Fix:
      - index watch: split into `validate`, `openWatchObservers` and `newWatchLoop`.
      - root command: a nested command table.
      - apirender: `collect` and `write`.
      - packread: one loop over bits 0-6, and a shared `decodeOffset`.
      - SDK: `scanPage`; benchgate: `parseFlags`.

24. **low — CLI boilerplate.**
    - Location: nine spinner closures (`internal/cli/cmd_backup.go:46`, `cmd_index.go:136`, `cmd_sync.go:52`, …); four identical doc-write closures (`cmd_doc.go:55-62`, `cmd_doc.go:133-140`, `cmd_doc.go:171-178`, `cmd_doc.go:212-219`); 34 `Fprint` error checks (`cmd_stats.go:180-205`, `cmd_diff.go:113-150`); `usageError` vs `validationError` used for the same outcome (`cmd_repo.go:52-58` vs `cmd_repair.go:61-69`); `cmd_integrity.go:78-80`; `ErrInvalidBatchCommits` missing from `errors.go:150-153`; `ui.go:76-78`; `cmd_serve.go:603-614`.
    - Problem: the same plumbing is written by hand in every command.
    - Fix: a generic `spinStep[T]`, a `runDocWrite`, and a sticky-error line writer. Use `validationError` after parsing. Classify everything in `errorClasses`, with one explicit compatibility class for the pinned exit codes.

25. **low — Process-wide state, and the CLI importing a driven adapter.**
    - Location: `internal/platform/logger.go:41-60`; `internal/cli/helpers.go:57-64`; `internal/cli/cmd_serve.go:504-515`; `internal/archtest/archtest_test.go:151`, `archtest_test.go:348`; `pkg/ledgerdbsdk/client.go:52`; `internal/infra/gitrepo/sync_fetch.go:20`, `gitrepo/push.go:33`.
    - Problem: every invocation, including an embedding program's `pkg/ledgerdb.Execute`, replaces slog's default logger, and serve swaps it after every request. The CLI imports `internal/platform`, a driven adapter, and the architecture test carries an exception for it. Two refspecs are mutable package `var`s.
    - Fix: a `Logging` family in `Deps`, implemented by wire (or install the logger once in `cmd/ledgerdb`), and remove the exception. Make the refspecs constants.

26. **low — Indirection in the composition roots.**
    - Location: `internal/wire/core/process.go:95-106`, `repo.go:17-21`, `sidecar.go:5-31`; `internal/wire/process.go:36-55`; `internal/wire/documents.go:13-68`; `internal/wire/repository.go:62-70`; `pkg/ledgerdbsdk/index.go:290-315`.
    - Problem:
      - The aliases exist "so that a composition root that may not import the git adapter can still name them", but `internal/archtest/archtest_test.go:158-161` lets roots import adapters.
      - Defined-type conversions save one allocation per process.
      - Pointer receivers on a value `Repo` force six `repo := p.repo(cfg)` lines.
      - The SDK hand-writes sidecar SQL through `core.SidecarTable`.
    - Fix: the SDK imports `gitrepo` and `sqliteindex` directly; use plain struct fields and value receivers; add `sqliteindex.Store.ReadDoc`.

27. **low — Error causes flattened with `%v` without a stated reason.**
    - Location: `internal/infra/gitrepo/push.go:125`, `clone.go:63`, `sync_fetch.go:155`, `stream_list.go:181`; `internal/infra/schema/document_validator.go:148`; `internal/app/dr/archive.go:105-110`; `internal/app/doc/cursor.go:81`, `cursor.go:85`.
    - Problem: `errors.Is` and `errors.As` cannot reach the cause. packread and `internal/app/doc/chain.go:185-190` do this on purpose and say why; these sites do not.
    - Fix: use a second `%w` (Go 1.20 and later), or document the reason at each site.

28. **low — Smaller duplications and round trips.**
    - Location: `internal/infra/backupfile/backup.go:300-315` vs `backup.go:267-276`; `internal/app/doc/get_service.go:50-64` vs `patch_service.go:149-163`; stream index assembly in four places (`internal/app/doc/chain.go:146-165`, `internal/app/dr/truncate.go:194-214`, `internal/app/chain/load.go:90-120`, `internal/app/integrity/verify_service.go:330-339`); `internal/app/doc/service.go:47-53` vs `internal/app/collection/service.go:138-146`; `pkg/ledgerdbsdk/index.go:255-275` vs `internal/app/doc/cursor.go`; the migrate schema through a temp file (`internal/infra/filesystem/migration_files.go:89-106`, `internal/app/migrate/service.go:303-305`); `PolicyStore` handed to the CLI and passed back (`internal/cli/deps.go:119-123`, `internal/app/collection/service.go:96-129`); `internal/app/dr/ports.go:126-136`.
    - Problem: the same logic exists twice, and two use cases talk through the file system.
    - Fix: shared helpers. Collection apply takes the schema bytes; `PolicyStore` is injected at construction; use one path rule.

29. **low — Behaviour that looks wrong (pinned, reported only).**
    - Location: `internal/infra/gitrepo/truncate.go:41-43` (lock file left in a non-repository); `internal/app/index/service.go:140-147`, `service.go:347-354` (`Reset=false` after the fallback; the test itself says "possible bug"); `internal/app/doc/revert_service.go:233-234`; `internal/app/dr/truncate.go:148-149`; `internal/domain/names.go:22-26` (".git" is accepted, which git fsck flags); `internal/cli/cmd_index.go:232-234` (the metrics server goroutine writes to stderr while the spinner draws); `internal/app/dr/types.go:67-74` (use-case errors name CLI flags).
    - Problem: misleading sentinels or texts, a stray lock file, and a stderr writer shared without a lock.
    - Fix: where compatibility allows, distinct sentinels, carrying `Reset` into the fallback result, and a repository check before locking. Route `onError` through the watch loop.

30. **medium (tests) — Two parallel suites and copied helpers.**
    - Location: `internal/app/inspect/service_test.go:13-84` vs `characterization_test.go:33-78`; `internal/app/index/service_test.go:890`, `service_test.go:1157` vs `sync_characterization_test.go:1102`, `sync_characterization_test.go:1591`; four fake stores in `internal/app/doc` (`service_test.go:26`, `write_characterization_test.go:58`, `write_guard_test.go:27`, `memstore_test.go:32`); `internal/app/dr/archive_characterization_test.go:214-307` copies `internal/infra/backupfile/characterization_test.go:63-154`; 16 clock fakes, 5 ID generators, 5 text-diff helpers; 11 ways to invoke the CLI (`internal/cli/execute_test.go:89-136`, `contract_test.go:279`, `contract_test.go:338`); golden plumbing copied in both `api_characterization_test.go` files.
    - Problem: the suite is about twice the size it needs to be. `TestCLIContract` does not even go through `runInvocation`, the path the binary uses.
    - Fix: one set of fakes per package. Add `internal/testutil` helpers: a clock, ID generator, `Diff`, `WaitFor`, `RequireGit`, `CheckGolden` and backup fixtures. One `invoke` built on `runInvocation`; merge the double and triple tables.

31. **medium (tests) — Reliability gaps and missing coverage.**
    - Location:
      - `internal/infra/gitrepo/tx_store_concurrency_test.go:255-265`, `tx_store_concurrency_test.go:446-462`: `t.Fatalf` is called from goroutines.
      - `pkg/ledgerdbsdk/watch_loop_test.go:152-204`: unbounded waits.
      - Fixed sleeps that can only pass vacuously: `internal/infra/telemetry/audit_characterization_test.go:287`, `internal/cli/cmd_serve_test.go:520`.
      - About 51 git calls read the developer's `~/.gitconfig`.
      - `wire.NewProcess` cannot take a clock or ID generator, which forces ULID and time scrubbers and wall-clock spins in `internal/cli/characterization_test.go:482`, `characterization_test.go:635`.
      - The architecture test misses `filepath.Abs` in use cases (`internal/app/paths/path.go:36`, `internal/app/collection/service.go:71`) and omits `os/user`, `crypto/rand` and `io/ioutil` from its I/O list.
      - No tests cover `internal/app/dr/truncate.go:113-120`, `internal/infra/backupfile/backup.go:165-169` or `pkg/ledgerdbsdk/index.go:324`. None of the bugs in items 3, 5, 6, 8, 13 and 15 has a test.
      - `tools/benchgate` is a separate module the root lint does not cover.
    - Problem: some failures would hang until `-timeout` instead of failing, results can depend on the developer machine, and the bugs found here are untested.
    - Fix: build test writes before spawning goroutines; use bounded waits; isolate the git config; add clock and ID options to `wire.NewProcess`; extend the architecture test; add the missing tests; lint the benchgate module.

32. **low — The lint configuration does not guard the standard.**
    - Location: `.golangci.yml:7-13`.
    - Problem: nothing enforces doc comments, `%w`, function length or nesting. Today's full doc coverage and short functions can erode without anyone noticing.
    - Fix: enable revive (`exported`, `package-comments`), errorlint, and funlen/gocognit with thresholds set at the current maxima.

### Reviewer C

1. **Score**: 6.5

   The build, `go vet`, gofmt and golangci-lint are all clean. The full suite passes with `-race`. The archtest enforces the layering, and only 25 of 1,120 production functions run past 60 lines. The score is held down by verified correctness, durability and concurrency defects on the core paths: a process crash, lost acknowledged writes, lost durable history, sidecar corruption and a credential leak.

2. **Sub-scores** (the items that would earn the points back are in brackets)
   - quality: **6.0** [1–8, 9–12, 17–29, 45–46]
   - structure: **7.0** [26, 30–34, 41, 49]
   - organization: **7.5** [42, 43]
   - readability: **7.5** [39, 43, 49]
   - compactness: **6.5** [36, 39–42]
   - comments: **7.0** [38, 39; false guarantees in 1, 2, 4, 21, 28, 34]
   - tests: **7.0** [35–37, 51]

3. **Recommendations**

1. **critical — Background compaction misuses `sync.WaitGroup`, so `Client.Close` can crash the host process**
   - **Location:**
     - `internal/infra/gitrepo/packcompact.go:264-266` (`wg.Wait`), `:283-307` (`wg.Add(1)` at `:291`), and the false comment at `:262`.
     - `internal/infra/gitrepo/runtime.go:178-179`.
     - `pkg/ledgerdbsdk/client.go:52`, `:117`, `:186-188`.
   - **Problem:**
     - Every write in background mode calls `Add(1)` from zero while `Wait` runs without the registry lock, which `sync.WaitGroup` forbids.
     - Reproduced: four clients writing while one goroutine calls `Close()` gives `panic: sync: WaitGroup is reused before previous Wait has returned` at `client.go:188`.
     - All SDK clients share one process-wide runtime, so closing one client blocks on every other client's compactions.
     - The compaction goroutine runs under `context.Background()` and cannot be cancelled. This breaks the rule that every goroutine has an owner, a cancellation and an end.
   - **Fix:**
     - Replace the WaitGroup with an in-flight counter guarded by `compactions.Mutex` plus a `sync.Cond` (`for n > 0 { cond.Wait() }`).
     - Give the runtime a context that `Close` cancels, and check it in `copyPackEntries`.
     - `Client.Close` waits only for its own repository path, or not at all.
     - Add a `-race` test of `Close` running concurrently with writes.

2. **high — Taking over a stale ref lock is not exclusive: an acknowledged write can be lost and a failed write published**
   - **Location:** `internal/infra/gitrepo/refupdate.go:273-298` (`createRefLock`), `:210-238` (`commit` renames whatever sits at `lockPath`), `:249-255` (`abort`). False claims at `:17-21` and `:266-267`.
   - **Problem:** stat, then `removeShared`, then an `O_EXCL` create is not atomic. One failing sequence with two processes A and B:
     - Both find the old lock L0 stale.
     - A removes L0 and creates LA. B then removes LA and creates LB.
     - A's commit renames LB over `refs/heads/main` and reports success, but A's commit is not in history.
     - B's rename fails with ENOENT and B reports failure, although its commit is the one published.
     - This is most likely right after a crash, when every retrying writer reaches the 30 s staleness at once.
     - The comment "O_EXCL makes exactly one of the concurrent callers, in any process, own the lock" is false.
   - **Fix:**
     - Serialize takeovers under a non-blocking exclusive flock on a side file. Under it, re-stat and remove only if `os.SameFile` matches the stale stat.
     - Keep the created lock's `FileInfo` in `refTxn` and check `os.SameFile` before the rename and before `abort` removes anything.
     - Add a test: a stale lock plus 8 concurrent `updateRefCAS` calls must give exactly one winner, and the ref must hold that winner's value.

3. **high — Compaction under relaxed durability deletes durable packs before the merged pack is on disk**
   - **Location:** `internal/infra/gitrepo/tx_store.go:111-115`; `internal/infra/gitrepo/packcompact.go:210-226`, `:378-444`, `:283-296`.
   - **Problem:**
     - With `sync=false`, `mergePacks` skips the writeout, barrier and directory flush, then `removePacks` unlinks the sources.
     - The sources can hold old history that other processes wrote with full durability.
     - After a power loss (for example ext4 with delayed allocation), the unlinks can survive while the merged data does not. That loses far more than "the latest writes" that `internal/domain/durability.go:34-37` admits for relaxed mode.
     - The background goroutine also reuses the `synced` value of whichever write scheduled it first.
   - **Fix:** always merge with a writeout, barrier and directory flush, whatever the durability of the write that triggered it. Remove the `sync`/`synced` parameters.

4. **high — Overlapping index syncs apply the same commits twice; an interrupted state sync leaves rows ahead of the recorded state**
   - **Location:**
     - `internal/app/index/service.go:226-231` and `:273-282` (`GetState` read outside the transaction, `SetState` unconditional); `:393-409` (only the last state batch moves the state).
     - False claims at `service.go:20-23`, `:73-75` and `internal/app/index/doc.go:20-22`, `:37-40`.
     - Reachable through `pkg/ledgerdbsdk/index.go:339-341` (watch plus `SyncIndex`) and through `index watch` plus `index sync` across processes.
   - **Problem:**
     - Two syncs that both read state C0 both replay C1. Puts and deletes are idempotent, but a patch is applied twice: a probe gave `{"n":[1,2,2]}` instead of `[1,2]`.
     - A history sync after a state sync interrupted between batches double-applies the same way.
   - **Fix:**
     - Make the recorded state a precondition checked inside the SQLite transaction: `SetState(ctx, expected, next)` fails with a sentinel when it matches no row, and the sync rolls back or restarts.
     - When a state sync's first committed batch is not its last, record `State{LastStateTree: base}`.
     - Correct the comments and add interleaving tests.

5. **high — A failed sync after a committed write is misreported (CLI says retryable, SDK returns an empty result), and the policy is duplicated**
   - **Location:** `internal/cli/autosync.go:36-42` together with `internal/cli/errors.go:118-123`; `pkg/ledgerdbsdk/doc.go:313-321`.
   - **Problem:**
     - Once `fn()` has committed, `ErrRemoteChanged`, `ErrRefChanged` and `ErrRepoBusy` from `Sync` are classed `retryable: true`. A client that follows that contract retries `doc patch` and applies a non-idempotent patch twice, or duplicates a put.
     - The SDK returns `PutResult{}` with the error, so the caller cannot learn what was committed.
     - The fetch → write → `Sync{PushFirst}` policy exists twice and has already diverged.
   - **Fix:**
     - Move auto-sync into one use case in `internal/app` that both roots call.
     - After a committed write, return a non-retryable "committed locally, publish failed" error carrying the commit and tx id (CLI `Details{"committed": true, ...}`; the SDK returns the result together with the error).
     - Test it with a fake `Remote`.

6. **high — `serve` and `repl` silently drop global flags**
   - **Location:** `internal/cli/cmd_serve.go:479`; `internal/cli/cmd_repl.go:146-156`.
   - **Problem:**
     - Only `--repo` (and `--json` for repl) is passed on; `--sync=false`, `--sign`/`--sign-key`, `--durability` and `--log-*` are parsed and then ignored.
     - So `ledgerdb --sign-key K serve` writes unsigned commits, and `--sync=false repl` publishes to origin (confirmed by a probe).
   - **Fix:** pass on every root persistent flag the invocation set explicitly (`PersistentFlags().Visit`), unless the request sets it; or reject those flags with a usage error. Pin the choice with tests.

7. **high — Git tokens are sent to any HTTP(S) host, including over plain `http://`**
   - **Location:** `internal/infra/gitrepo/auth.go:52-70`; pinned at `internal/infra/gitrepo/characterization_exports_test.go:701-703`, `:735`.
   - **Problem:** the first of `LEDGERDB_GIT_TOKEN` / `GITHUB_TOKEN` / `GH_TOKEN` is sent as basic auth to whatever host origin names, in clear text over http.
   - **Fix:**
     - Never send credentials over `http://` without an explicit opt-in.
     - Send `GITHUB_TOKEN`/`GH_TOKEN` only to github.com or a configured GitHub Enterprise host; keep `LEDGERDB_GIT_TOKEN` for any https host.
     - If compatibility requires the old behaviour, put it behind a flag.

8. **high — In amend mode, `sync --on-conflict ours` overwrites documents that only the remote changed**
   - **Location:** `internal/infra/gitrepo/sync_replay.go:166-169` (a commit without parent is diffed against the empty tree), `internal/infra/gitrepo/sync_tree.go:294-300`, `internal/infra/gitrepo/sync_replay.go:134-140`.
   - **Problem:**
     - Every document in the parentless local commit that differs from the remote counts as a conflict, including documents the local side never touched.
     - "ours" then writes the stale local version over the remote and pushes it. A probe replaced the remote's `{"v":"remote"}` with `{"v":0}`.
   - **Fix:** diff a parentless commit against the last remote tip local main integrated (from `logs/refs/heads/main`, or the pre-fetch `refs/remotes/origin/main`). Use the empty tree only when neither is known. Add the probe as a regression test.

9. **medium — Five separate git subprocess runners with inconsistent environments**
   - **Location:** `internal/infra/gitrepo/bundle.go:127-130` (`runGitInRepo`, used by gc, bundle and restore), `internal/infra/gitrepo/gc.go:28-30`, `internal/infra/gitrepo/truncate.go:141-151`, `internal/infra/gitrepo/tx_store.go:703-723`; compare `internal/infra/gitrepo/maintenance.go:711-738`.
   - **Problem:**
     - Only maintenance strips `GIT_DIR`, `GIT_OBJECT_DIRECTORY` and `GIT_ALTERNATE_OBJECT_DIRECTORIES`. Inside a git hook or some CI environments, `gc --prune=now` or `bundle` can work on another repository, and signed or plan commits can land in another object store.
     - Only `runRepoGit` maps a cancelled context; the others report "signal: killed".
   - **Fix:** one git runner (scrubbed environment, explicit `--git-dir`, `GIT_TERMINAL_PROMPT=0`, stderr captured, `ctx.Err()` returned) used by every call.

10. **medium — Durability gaps outside `PutTx`**
    - **Location:**
      - `internal/infra/gitrepo/refupdate.go:229-237`: under full durability, a failed device flush after the rename is dropped (`_ = t.ops.fullDir(...)`).
      - `internal/infra/gitrepo/sync_durability.go:85-100` and `internal/infra/gitrepo/push.go:349-352`: the system-git fetch fallback leaves loose objects, and only new packs are flushed (a probe showed 0 → 16 loose objects).
      - `internal/infra/gitrepo/clone.go:58-77`: the clone flushes nothing.
      - `internal/infra/gitrepo/collection.go:52`, `:67`: schema.json and indexes.json are rewritten in place.
      - `internal/infra/gitrepo/store.go:150-168`: `WriteManifest` writes db.yaml in place with no fsync, although `internal/infra/gitrepo/manifest.go:306-335` is an atomic writer.
      - `internal/infra/gitrepo/truncate.go:96-110`: the plan commit is not flushed before its ref.
      - `internal/infra/backupfile/restore.go:180-200`, `:319-336`: restored files are not flushed.
    - **Problem:**
      - These break the package's rule that objects reach disk before the ref, and can leave torn files after a crash.
      - Without any crash, the schema validator (run on every write) and the index sync can read a partial schema.json.
      - Full durability acknowledges a write whose flush failed.
    - **Fix:**
      - One `writeFileAtomic(path, data, mode)` helper (temp file, fsync, rename, directory fsync) for every file write.
      - Flush new loose objects after `git fetch`, or pass `-c fetch.unpackLimit=1`.
      - Flush the clone's pack, refs and config, and truncate's commit before its ref.
      - Return a distinct "committed, durability unknown" error when the final flush fails.

11. **medium — Compaction swallows its errors and ignores its context**
    - **Location:**
      - `internal/infra/gitrepo/tx_store.go:114` and `internal/infra/gitrepo/packcompact.go:296` (`_, _ = compactPacksIfDue`).
      - `internal/infra/gitrepo/packcompact.go:177-186`: ctx only reaches `LockRepoShared(ctx, repoPath, 0)`, and with timeout 0 `internal/infra/gitrepo/repolock.go:117-120` returns before reading it.
      - `internal/infra/gitrepo/packcompact.go:378-596`: the merge loop takes no ctx.
    - **Problem:** a corrupt small pack makes every later write redo the failing merge (inline in the CLI), and nothing reports it.
    - **Fix:** report the error through a hook, log or metric; remember the pack set that failed and skip compaction until it changes; check ctx per source and per batch of entries.

12. **medium — Locks held where they stall other work**
    - **Location:**
      - `internal/infra/gitrepo/repocache.go:96-131`: the handle mutex is held for the whole operation, reads included.
      - `internal/infra/gitrepo/tx_store.go:136-139`, `:162-166`, `:209`: the write keeps the handle through its backoff sleeps.
      - `internal/infra/gitrepo/sync_fetch.go:76-84`: the fetch lock is a plain `sync.Mutex` held across network I/O.
      - `internal/infra/gitrepo/ledger_refs.go:129-136`: takes the handle only to find the git directory.
    - **Problem:**
      - Each compare-and-swap lost to another process stalls every read of that repository in the process for up to about 375 ms.
      - A fetch queued behind a hung fetch cannot be cancelled.
    - **Fix:** release the handle around `sleepWithBackoff` and re-acquire it per attempt; use a per-key semaphore (a channel) that selects on `ctx.Done()`; use `resolveGitDir` in `ledger_refs.go`.

13. **medium — Avoidable costs on the index sync hot path**
    - **Location:**
      - `internal/infra/sqliteindex/store.go:1043-1049`, `:1088-1106`: SQL is built with `Sprintf` and run with `ExecContext` per document, called from `internal/app/index/service.go:673`, `:710`; nothing is prepared and reused.
      - `internal/app/index/service.go:703-704`: every stored snapshot is canonicalized again.
      - `internal/app/index/service.go:620-624`, `:651-653`: a full duplicate scan of each unique spec on every sync.
      - `internal/infra/gitrepo/state_walk.go:58-78`, `:126-138`: each state batch re-descends from the root and rebuilds base maps, about O(N²/B) on flat-layout collections.
    - **Fix:**
      - Per-table prepared statements on `storeTx`.
      - Skip canonicalization for snapshots, which writers already store canonical.
      - Run the full unique scan only when the specs changed or an index was rebuilt.
      - Keep the decoded resume path between batches.
      - Benchmark each change.

14. **medium — Avoidable costs on the document read and write paths**
    - **Location:**
      - `internal/infra/gitrepo/repocache.go:126-131`, `:574-596`: every operation lists `objects/pack`, with an lstat and a `Sprintf` per file.
      - `internal/infra/gitrepo/tx_store.go:568` with `internal/infra/gitrepo/durability.go:137-148`: each new object is copied and SHA-1-hashed twice.
      - `internal/infra/gitrepo/tx_store.go:146`, `:667-669`: options parsed on every write.
      - `internal/infra/gitrepo/tx_read.go:430-450` and four copies: `io.ReadAll` on blobs whose size is known.
      - `internal/infra/gitrepo/stats.go:186-200`: `AheadBehind` walks both full histories even when the refs are equal.
      - `internal/wire/core/repo.go:67`, `:76`, `:86`, `:96`: a new ULID generator (4 KiB filled from `crypto/rand`) per write service.
    - **Fix:**
      - Cache a digest of the pack set (name, size, mtime).
      - Trust the hash of objects the batch created.
      - Parse options once in `NewStore`.
      - One `readBlob` helper that allocates `Size` once.
      - Return early in `AheadBehind` when the hashes match, and walk in lockstep otherwise.
      - One generator per `Process`.

15. **medium — Integrity verify never checks that a stream's transactions belong to that stream**
    - **Location:** `internal/app/integrity/verify_service.go:318-349`; the definition of a valid stream at `internal/app/integrity/doc.go:6-12`.
    - **Problem:** a misfiled stream, or a chain mixing documents, passes `integrity verify` and the restore's deep verify. Reads by key would then serve another document's history.
    - **Fix:** for every chain entry, require `path.Base(path) == "DOC_" + HDSHash(tx.Collection, tx.DocID)` and a path under `documents/<collection>/`. Report a mismatch under a new issue code.

16. **medium — Doctor reports cancellation and I/O errors as repository damage**
    - **Location:** `internal/app/doctor/service.go:332-337`, `:394-397`, `:490-494`.
    - **Problem:** any `DetectFormat` error, `context.Canceled` included, becomes CRITICAL with the advice "run `ledgerdb repair manifest`".
    - **Fix:** return `ctx.Err()` after each port call when ctx has ended. Give the repair advice only when `errors.Is(err, domain.ErrFormatAmbiguous)`. Add a cancellation test.

17. **medium — Backup reads db.yaml, collections/ and migrations/ after the bundle**
    - **Location:** `internal/app/dr/backup.go:141-164` (bundle at `:152`, `RepoFiles` at `:155`).
    - **Problem:** a migration applied during a backup can be recorded as applied in the archive while its transactions are missing from the bundle. After a restore, `migrate apply` skips it for good, silently.
    - **Fix:** stage copies of these small files before `Bundle`, archive the copies, and document the invariant "db.yaml never names a migration the bundle lacks".

18. **medium — Restore cleanup runs in the wrong order, the target can be raced, and nothing is published atomically**
    - **Location:** `internal/app/dr/restore.go:109-114`, `:178-181`, `:92-118`; `internal/app/dr/ports.go:35-38`; `internal/infra/gitrepo/bundle.go:88`.
    - **Problem:**
      - Both cleanups delete before calling `forgetRepo`, so on Windows the cached handle's open pack files block the delete.
      - A target that appears while the archive is extracted is accepted, and a later failure deletes it.
    - **Fix:** call `forgetRepo` before `undo()` and `removeTmp()`; restore into a sibling directory, verify it, flush it, then rename it into place.

19. **medium — `ExplainQueryPlan` builds an unencoded `file:` URI**
    - **Location:** `internal/infra/sqliteindex/explain.go:60` (the guarantee is at `:39-40`). Other builders: `internal/infra/sqliteindex/store.go:146-174`, `internal/infra/sqliteindex/snapshot.go:145-153`, `internal/infra/sqlitemaint/sidecar.go:140-162`.
    - **Problem:**
      - A `#` or `?` in the path drops `mode=ro` and opens or creates a different file read-write (confirmed).
      - `mode=ro` on a closed WAL sidecar leaves `-wal`/`-shm` files behind.
    - **Fix:** one percent-encoding URI helper for all four builders; `mode=rw` with `query_only(1)` for explain.

20. **medium — Sidecar table and index names collide**
    - **Location:** `internal/infra/sqliteindex/store.go:1222-1224` and `:1009-1025` (`"collection_"+name`); `internal/infra/sqliteindex/store.go:768-770` and `:695-710` (`idx_<table>_<spec>`).
    - **Problem:**
      - SQLite table names ignore case, so "users" and "Users" share one table and overwrite each other's rows.
      - A collection named "registry" breaks every sync.
      - Collection `x` with spec `a_b` and collection `x_a` with spec `b` get the same index name, and each sync drops the other's index.
    - **Fix:** check new names against `sqlite_master` and the reserved names, ignoring case, and give a colliding new registration a hash suffix; check `tbl_name` before dropping an index.

21. **medium — The audit log drops write errors, leaks its file, and races with the watch output**
    - **Location:** `internal/infra/telemetry/audit.go:155-156`, `:187-188`, `:239-244`; `internal/cli/cmd_index.go:247-253`, `:275-283`.
    - **Problem:**
      - After one write error, `bufio.Writer` silently drops every later record.
      - `Close` returns before closing the file when the final flush fails.
      - The flusher goroutine and `writeIndexSyncResult` write to the same stdout with no shared lock. `-race` reports it with a buffer, and on a terminal the text and JSON lines interleave.
    - **Fix:** add an `onError` callback to `Start`; always close the file; share one mutex-guarded writer between the command and the adapters; print `Close`'s error in the CLI.

22. **medium — The SDK's `Close`, `StartIndexWatch`, `StopIndexWatch` and `OpenIndex` race with each other**
    - **Location:** `pkg/ledgerdbsdk/client.go:186-199`; `pkg/ledgerdbsdk/index.go:64-96`, `:482-523`, `:665-677`.
    - **Problem:**
      - In a probe, 38 of 40 attempts left a watch running after `Close` returned, syncing a closed database and still registered.
      - Concurrent stoppers return before the loop has ended.
      - Two concurrent `OpenIndex` calls leak a handle.
    - **Fix:** `Close` takes `watchMu` then `mu`, detaches the watch and the sidecar together, then cancels, waits and closes; a "stopping" state shared by all stoppers; `OpenIndex` re-checks under `mu`.

23. **medium — The SDK's error contract is incomplete**
    - **Location:** `pkg/ledgerdbsdk/errors.go:12-68`; `pkg/ledgerdbsdk/doc.go:90-94`, `:278-289`; `pkg/ledgerdbsdk/durability_test.go:22`.
    - **Problem:**
      - There is no exported sentinel for repo busy, ref changed, document deleted, tx not found or invalid durability, so callers must match error text. The SDK's own test imports `internal/domain` to match one.
      - `Push` returns `domain.ErrSyncConflict` unmapped, while `Sync` maps it.
    - **Fix:** export aliases, as `ErrHeadChanged` already is; map `Push` the same way as `Sync`.

24. **medium — The SDK's index sync differs from the CLI's, and the SDK copies the watch loop**
    - **Location:** `internal/wire/core/repo.go:109-118` against `internal/wire/index.go:31`; `pkg/ledgerdbsdk/index.go:382`, `:406-462`, `:525-574` against `internal/app/index/watch.go:12-14`, `:85-145`.
    - **Problem:**
      - SDK syncs never read indexes.json, so they build no secondary indexes and `UniqueViolations` goes stale.
      - The backoff loop is use-case logic duplicated inside a composition root.
    - **Fix:** build the spec reader in `core.Repo.IndexSyncService` for both roots; drive `indexapp.WatchLoop` from the SDK goroutine; have `WatchLoop` validate its options.

25. **medium — `QueryPaginated` appends `LIMIT`/`OFFSET` on the query's last line**
    - **Location:** `pkg/ledgerdbsdk/index.go:193`, `:239-241`.
    - **Problem:**
      - A query ending in a `-- comment` swallows the clause, so the caller gets the same first page forever.
      - `hasOrderBy` rejects `ORDER\nBY`.
    - **Fix:** append `"\nLIMIT ? OFFSET ?"` with bound arguments; match ORDER BY with `(?i)\border\s+by\b`.

26. **medium — Sync correctness edge cases**
    - **Location:** `internal/infra/gitrepo/sync_tree.go:358-363`; `internal/infra/gitrepo/sync.go:210-218`, `:257-266`, `:331-342`; `internal/infra/gitrepo/push.go:33`, `:100-109`; `internal/infra/gitrepo/sync_replay.go:236-251` with `internal/infra/gitrepo/tx_store.go:717-719`.
    - **Problem:**
      - A collection named `DOC_*` is treated as a single stream, so independent writes to it conflict (probe-confirmed).
      - `RemoteHead` can name a head that was never pushed.
      - go-git moves the tracking ref itself, without lock or reflog, so `advanceTrackingRef` never succeeds.
      - Signed replays replace the author and date, although the comment says they are kept.
    - **Fix:** apply the `DOC_` test only below the collection level; push an explicit hash through a remote with no fetch refspecs; pass the original author and date to `commit-tree`.

27. **medium — The CLI has no signal handling, and dry runs reach the remote**
    - **Location:** `internal/cli/execute.go:58`; `internal/cli/cmd_serve.go:318-321`, `:341-373`; `internal/cli/cmd_repl.go:49`, `:157`; `internal/cli/cmd_migrate.go:47-55`; `internal/cli/cmd_maintenance.go:84-96`; `internal/cli/cmd_serve.go:429` with `internal/cli/cmd_doc.go:391-407`.
    - **Problem:**
      - Every command runs under `context.Background()`, so the dr cleanup code written for cancellation never runs on Ctrl-C.
      - Ctrl-C kills the whole REPL rather than the current line.
      - `--dry-run` goes through `runWithAutoSync`, so it fetches and pushes.
      - serve tells clients to send content in `"stdin"`, which no command reads.
    - **Fix:** `signal.NotifyContext` in `Execute` (a second signal kills; exit 130); dry runs bypass auto-sync; support `--file -`, or correct the advice.

28. **medium — Optional capabilities are found by type assertion, and their fallbacks run only with test fakes and behave differently**
    - **Location:** `internal/app/doc/chain.go:48`, `internal/app/doc/log_service.go:125`, `internal/app/doc/revert_service.go:123`; `internal/app/integrity/verify_service.go:99-118`, `:223-304`; `internal/app/dr/restore.go:261-265`.
    - **Problem:**
      - `*gitrepo.Store` implements every capability, so the fallbacks are production-dead.
      - They give different results from the walking path (probe-confirmed: revert by a duplicated tx id, a v2 cursor off the head chain, duplicate bytes in Log), contrary to `internal/app/doc/log_service.go:53-55`, `:86-88` and `internal/app/doc/revert_service.go:53-55`.
      - A wiring mistake becomes a runtime error instead of a compile error.
    - **Fix:** declare the capabilities as explicit constructor ports (`NewVerifyService(scanner, refs, ...)`, a `StreamWalker` port in the doc services, a `RepoForgetter` port in `RestoreService`) and move the fallbacks into test helpers.

29. **medium — CLI `Deps` act as a service locator, and application policy sits in the CLI**
    - **Location:** `internal/cli/deps.go:67-77`, `:103-116`; `internal/cli/cmd_serve.go:590-604`, `:650-694`; `internal/cli/cmd_repl.go:122-124`, `:145-158`.
    - **Problem:**
      - Every factory returns a concrete use case, so no CLI test can fake one; all CLI tests run real git, none in parallel.
      - serve's maintenance scheduler (use-case logic) lives in the driving adapter.
      - The REPL re-implements the executor: a line's own `--json` is ignored when its error is printed, and serve/repl can nest.
    - **Fix:** factories return one-method interfaces declared next to their commands; move the scheduler into `internal/app` with a clock port; run each REPL line through `runInvocation`.

30. **medium — Sync's business rules live in the git adapter**
    - **Location:** `internal/infra/gitrepo/sync_resolve.go:31`, `:90-103`, `:141-144`; `internal/wire/remote.go:10-12`, `:34`.
    - **Problem:**
      - Conflict granularity, the three-way classification of changes and building "ours" resolutions are use-case decisions, and they can only be tested with real repositories and remotes.
      - The adapter also re-implements `txFileName`.
    - **Fix:** move classification and resolution into `internal/app` behind a small tree-read port, and call `txFileName`.

31. **medium — Migrate applies each schema through a temporary file**
    - **Location:** `internal/app/migrate/service.go:74-93`, `:303-305`; `internal/infra/filesystem/migration_files.go:71-106`; `internal/app/collection/service.go:58-94`.
    - **Problem:** a port method and file I/O exist only to fit `Apply`'s path argument. The tests have to set TMPDIR, which stops them running in parallel.
    - **Fix:** add `ApplySchema(ctx, repoPath, collection, schema []byte, indexes)`; delete `WithSchemaFile` and the TMPDIR setup.

32. **medium — archtest does not enforce what it claims**
    - **Location:** `internal/archtest/archtest_test.go:56-64`, `:69-72`, `:97-108`, `:151`.
    - **Problem:**
      - `ringOf` matches string prefixes, so `internal/cli` also matches `internal/client` and `pkg/ledgerdb` matches `pkg/ledgerdbx`.
      - The I/O denylist misses `path/filepath`, and use cases already do I/O through `filepath.Abs` (`internal/app/paths/path.go:36`, `internal/app/collection/service.go:71`).
      - "The SDK links neither cobra nor Prometheus" is checked only as "the SDK does not import `internal/wire`".
      - The CLI may import every leaf package and the whole of `internal/platform`.
    - **Fix:** match whole path elements; add selector-level checks (`filepath.Abs`, `Glob`, `Walk*`, `time.Now`) for the inner rings; check the transitive imports of `pkg/ledgerdbsdk`; allow the CLI only `internal/buildinfo` among leaves; remove the platform exception (see 44).

33. **medium — No tests exactly where the bugs are**
    - **Location:** `pkg/ledgerdbsdk` (`Close` concurrent with writes or with `StartIndexWatch`); `internal/infra/gitrepo/refupdate_test.go` (stale-lock takeover); `internal/app/index` (overlapping syncs); `internal/infra/gitrepo/durability_test.go`; `internal/infra/packread/pack.go:154-230`, `internal/infra/packread/idx.go:123-125`, `:371-425`; `internal/app/integrity/scan_test.go:488-494`; `internal/cli/cmd_serve_test.go:408`.
    - **Problem:**
      - No test injects a failure through `durabilityOps`, the seam built for it.
      - Every compaction test uses relaxed durability.
      - packread's corruption branches are never checked for their outcome, and `Refresh` has 0% coverage.
      - The integrity issue codes `IssueTxDecode`, `IssueTxInvalid`, `IssueHeadRead`, `IssueTxRead` and `IssueTxMissing` are never asserted.
      - dr rollback after an `Install` failure or a verifier error is untested.
      - The cancellation test cancels before calling `Verify`.
      - serve's shutdown is never tested.
    - **Fix:** add these tests: table-driven corruption cases with the existing `charPack` fixture, a test with more than 32 packs to force eviction, flush-failure injection, and concurrency tests under `-race`.

34. **medium — Two overlapping generations of tests, test-only rendering paths, and timing**
    - **Location:**
      - `internal/app/doc`: six store fakes (`service_test.go:13-108`, `write_guard_test.go:21-127`, `write_characterization_test.go:51-140`, `memstore_test.go:32-244`).
      - `internal/app/index/service_test.go` against `sync_characterization_test.go`; duplicate fakes in doctor and maintenance; `internal/domain/{tx,hds,names}_test.go` are subsets of the characterization tables.
      - `internal/cli/contract_test.go:279-299` re-implements error rendering, and there are about 8 CLI runners.
      - `pkg/ledgerdbsdk/config_characterization_test.go:17-47` reads gitrepo internals by reflection.
      - Sleeps: `internal/cli/cmd_serve_test.go:520`, and `internal/infra/gitrepo/tx_store_write_test.go:175-181`, which races a 30 ms sleep against a jittered backoff.
      - `TestCASRetryDistribution_Ramp` (`internal/infra/gitrepo/tx_store_concurrency_test.go:169-376`) asserts almost nothing, and concurrency tests call `t.Fatalf` from worker goroutines.
    - **Fix:**
      - One recording fake per port per package; delete legacy tests the `TestChar*` tables already cover.
      - One CLI runner built on `runInvocation`.
      - Hooks or an injected clock instead of sleeps.
      - Assert in the ramp test that no acknowledged write is lost; use `t.Error` plus return in goroutines.

35. **low — The performance gate cannot see compaction, and benchgate validates no flag**
    - **Location:** `bench/writes_test.go:14-22`, `:63-74`; `bench/cli_test.go:95-122`, `:191`; `tools/benchgate/main.go:91-99`; `tools/benchgate/gate.go:149`, `:278-286`.
    - **Fix:**
      - Add a gated benchmark that times compaction over 24 or more packs; raise `BenchmarkCLIDocPut` above 24 iterations.
      - Remove `ReportAllocs` from the out-of-process serve benchmark.
      - Validate alpha, thresholds and min-samples; make `timedByMedian` respect `-ignore`.

36. **low — CLI start-up costs**
    - **Location:** `internal/buildinfo/buildinfo.go:63-91`, called on every command-tree build from `internal/cli/root.go:82`; `internal/wire/index.go:11`.
    - **Problem:** the build info is re-parsed on every invocation, serve request and REPL line, and Prometheus initializes on every run although only `index watch --metrics` needs it.
    - **Fix:** parse once with `sync.OnceValue`; keep `client_golang` off the default path; add a `ledgerdb version` start-up benchmark to the gate.

37. **low — Comments that are wrong or stale (besides those in items 1, 2, 4, 19 and 26)**
    - **Location:**
      - gitrepo: `internal/infra/gitrepo/durability_darwin.go:34-36` (the full flush runs after the rename); `tx_store.go:90-91`; `refupdate.go:196-197`; `durability.go:185`; `repocache.go:395`; `state_walk.go:19-20`; `stats.go:314-315`; `doctor.go:27-28`.
      - Other adapters: `internal/infra/backupfile/backup.go:80-84` ("lies below repoPath" is not checked); `internal/infra/sqliteindex/store.go:256-264` (Reset's "fresh sqlite_master" is false after maintenance adds `sqlite_stat*`, and the error list is incomplete).
      - Use cases: `internal/app/dr/backup.go:129-131`; `internal/app/integrity/doc.go:12-13`; `internal/app/repo/clone_service.go:64-66`.
      - CLI: `internal/cli/cmd_sync.go:23-25`; `internal/cli/cmd_serve.go:50-57` ("restore" listed as mutating); `internal/cli/execute.go:20-22`.
      - Roots: `internal/wire/core/repo.go:17-21` and `internal/wire/core/sidecar.go:5-8` (aliases justified by a rule nothing enforces); `pkg/ledgerdbsdk/doc.go:57-59`.
      - References to docs/refactor/PLAN.md in production docs: `pkg/ledgerdbsdk/client.go:7`, `internal/archtest/doc.go:3`.
    - **Fix:** correct each comment; remove the refactor-plan references.

38. **low — Comment boilerplate and unmeasured rationales**
    - **Location:**
      - 89 lines of `Time: O(1) | Space: O(1).` on trivial factories and constructors, for example `internal/wire/documents.go:21-68` and `internal/wire/core/repo.go:42-107`. internal/wire has more comment lines than code.
      - Rationales that bend APIs without a measurement: `internal/app/doc/service.go:33-41` (`locate`'s signature, justified by escape analysis); `:154`, `:162` (`seal` takes a pointer because a transaction is "large", then copies it at once); `internal/app/doc/revert_service.go:204-206`.
    - **Fix:** drop Time/Space lines from functions with no loop, I/O or relevant allocation; measure these trade-offs, or simplify the APIs.

39. **low — Dead and test-only code**
    - **Location:**
      - Unused options and fields: `internal/infra/telemetry/audit.go:71-76` (`AuditOptions.FlushInterval`, pinned and worked around at `internal/wire/index.go:62-65`); `internal/app/doc/types.go:64-68` with `internal/app/doc/service.go:194-195`, `:200-205` (the unused `StateTxHash`/`StateTx` cost one SHA-256 per patch; fill-ins exist only for fakes).
      - Exported for tests only: `internal/domain/hds.go:55-64` (`HDSPath`); `internal/infra/sqliteindex/store.go:71-73` (`Open`); `internal/infra/telemetry/metrics.go:149-151` (`Registry`); `internal/app/dr/types.go:94-97`; `internal/cli/errors.go:239-246` (`ExitCode`).
      - Constructors that only return the zero value: `internal/infra/sqlitemaint/sidecar.go:46-49`.
      - Duplicate or test-only state: `internal/app/chain/follow.go:45`, `:102`, `:176-182`, and `internal/app/chain/load.go:68` (two identical option types); `internal/infra/gitrepo/durability.go:65-66`; `internal/infra/gitrepo/repocache.go:287-290`.
      - Unreachable or never produced: `internal/infra/gitrepo/tx_store.go:516-519` (unreachable branch); `internal/app/maintenance/snapshot_service.go:16-19` (`IssueHeadRead`).
      - Dead CLI branches and duplicates: `internal/cli/usage.go:38-62` (rows that can never match); `internal/cli/cmd_stats.go:199-205`; `internal/cli/cmd_serve.go:553-574`.
    - **Fix:** delete them, together with the tests that pin them.

40. **low — Layers that only forward a call, and single-use helpers**
    - **Location:** `internal/wire/process.go:36-68` and `internal/wire/maintenance.go:18-32` (`type Process core.Process` forces hand forwarding); `internal/wire/core/repo.go:27-29` (pointer receivers force `repo := p.repo(cfg)` six times in `internal/wire/documents.go`); `internal/wire/core/sidecar.go:19-31`; `internal/infra/gitrepo/store.go:134-145`; `internal/infra/gitrepo/tx_store.go:676-678`; `internal/infra/gitrepo/refupdate.go:417-419`; `internal/infra/gitrepo/index_source.go:34-37`; `internal/app/maintenance/gc_service.go:40-46`; `internal/cli/ui.go:68-78`; `internal/cli/helpers.go:66-73`.
    - **Fix:** embed `*core.Process`; use value receivers on `core.Repo`; delete the forwarders.

41. **low — Duplicated mechanisms**
    - **Location:**
      - The atomic writer, three times: `internal/infra/gitrepo/manifest.go:306-335`, `internal/infra/gitrepo/collection.go:123-143`, `internal/infra/gitrepo/maintenance.go:490`.
      - Blob reads, five times: `internal/infra/gitrepo/tx_read.go:430-450`, `index_source.go:362-375`, `:473-483`, `sync_tree.go:146-165`, `stats.go:407-415`.
      - Transaction listing: `internal/infra/gitrepo/index_source.go:391-452`, `:463-491` against `stats.go:331-427` (puts returned twice, pinned as "looks like a bug").
      - Tree-entry lookups, three times: `internal/infra/gitrepo/sync_tree.go:77-84`, `format_detect.go:331-338`, `stream_list.go:473-482`.
      - The pack publish sequence: `internal/infra/gitrepo/packwrite.go` against `internal/infra/gitrepo/packcompact.go:378-444`, with inconsistent cleanup.
      - The full stream read: `internal/app/doc/chain.go:146-165` against `internal/app/chain/load.go:90-120`, which give different errors.
      - Constants: `internal/infra/txv3/codec.go:157-185`; `internal/app/doctor/service.go:74-76` against `internal/infra/gitrepo/refupdate.go:21`; ref names repeated in `internal/app/doctor/service.go:83`, `internal/app/stats/service.go:16-17` and `internal/infra/gitrepo/tx_store.go:34`.
      - Misplaced helpers: `Fetch` in `index_source.go`, `runGitInRepo` in `bundle.go`, `syncDir` in `refupdate.go`.
    - **Fix:** one helper for each; ref names and the stale-lock age in `internal/domain`; move helpers to the files that own their concern.

42. **low — Long functions, switch chains that should be tables, oversized files**
    - **Location:**
      - CLI: `internal/cli/cmd_index.go:185-301` (117 lines); `internal/cli/root.go:65-149` (85); `internal/cli/cmd_integrity.go:38-104`; `internal/cli/cmd_stats.go:145-210`.
      - packread: `internal/infra/packread/pack.go:323-404`, `:154-230`; `internal/infra/packread/reader.go:608-677`.
      - sqliteindex: `internal/infra/sqliteindex/store.go:383-463`, with five identical DDL blocks that should become a table, as `Reset` already is at `:310-318`.
      - gitrepo: `internal/infra/gitrepo/tx_store.go:142-213`; `tx_read.go:174-244`; `truncate.go:50-120`; `manifest.go:94-164` (a key-to-parser table would replace the switch); `clone.go:159-227`; `packcompact.go:378-444`.
      - dr: `internal/app/dr/restore.go:87-151`.
      - Oversized files: `internal/infra/sqliteindex/store.go` (1,232 lines) and `internal/infra/gitrepo/maintenance.go` (922 lines).
    - **Fix:** split the functions into validate / open / run steps; split each large file by concern.

43. **low — Mutable package-level state**
    - **Location:**
      - `pkg/ledgerdbsdk/client.go:52`, `:117`: the global `process`; every `New` switches background compaction on for the whole process, and `Close` never releases its handles.
      - `internal/platform/logger.go:59` via `internal/cli/helpers.go:57-64` and `internal/cli/cmd_serve.go:510`: `slog.SetDefault` on every invocation, serve request and REPL line.
      - Maps and slices: `internal/app/doctor/service.go:41`; `internal/infra/gitrepo/maintenance.go:206`; `internal/infra/gitrepo/fsretry.go:21`; `internal/infra/gitrepo/push.go:190`, `:292`, `:356`; `internal/infra/sqliteindex/explain.go:26`.
    - **Fix:** create the SDK runtime lazily or take it through an explicit option, and release a repository's handle when its last client closes; install the logger once in `Execute`, or inject it (which also removes the platform exception in 32); turn the tables into arrays, constants or functions.

44. **low — Inconsistent error wrapping and classification**
    - **Location:**
      - Cause flattened with `%v` (`%w` can appear more than once): `internal/infra/schema/document_validator.go:148`; `internal/infra/gitrepo/sync_fetch.go:94`; `internal/infra/gitrepo/stream_list.go:179-181`, where any error resolving `Since`, I/O included, becomes `ErrBaseCommitNotFound`.
      - Misclassified: `internal/infra/gitrepo/tx_store.go:442-443` (any stat error becomes `ErrRepositoryNotExists`); `internal/app/migrate/service.go:286-296` (a malformed migration file has no sentinel and exits 1); `internal/app/dr/restore.go:115-117` (a bundle git rejects is not `ErrInvalidBackup`).
      - Missing context: `internal/app/index/service.go:556-562`, `:714-716` (sync errors carry no commit or document); `internal/app/chain/rehydrate.go:161-164` (a failed patch loses its tx hash).
      - CLI: `internal/cli/usage.go:72-84` classifies errors by matching cobra's text; local re-classification in `internal/cli/cmd_integrity.go:66-68`, `:78-80`, and the same error classed differently in `internal/cli/cmd_repo.go:52-59` and `internal/cli/cmd_repair.go:61-69`.
      - SDK: `pkg/ledgerdbsdk/errors.go:88-90`, where `Error()` dereferences a nil `cause` on a caller-built value.
    - **Fix:** wrap with `%w`; classify only not-found as `ErrBaseCommitNotFound`; add the missing sentinels; mark usage errors where they arise and delete the text table.

45. **low — Concurrency hygiene**
    - **Location:**
      - `internal/app/integrity/verify_service.go:187-212`: `close(jobs)` and `wg.Wait()` are not deferred, and workers have no `recover`, so a panic leaks or kills workers inside serve.
      - `internal/app/maintenance/run_service.go:245-266`, `:505-530`: `Unlock` is not deferred, the record is written after unlocking, and the unlock error is dropped when a step also failed.
      - `internal/infra/gitrepo/packcompact.go:285-290`: the compaction registry is keyed by the raw path, not `repoCacheKey`.
      - `internal/cli/cmd_serve.go:383-410`: request lines have no size limit, and the reader goroutine stays blocked on stdin after shutdown.
      - `internal/infra/gitrepo/sync.go:307-309`: the sync backoff is uncapped while the SDK exposes `MaxAttempts`.
      - `internal/infra/gitrepo/sync.go:157`: a fetch that loses the tracking-ref race is not retried.
    - **Fix:** defer close-then-wait and recover in each worker; defer unlock and use `errors.Join`; key by `repoCacheKey`; cap the line size and the backoff; add that fetch error to the retry set.

46. **low — The pack reader's cache drops a pack without dropping its bases, and undercounts memory**
    - **Location:** `internal/infra/packread/reader.go:331-336` (contradicts `:377-379`); `internal/infra/packread/pack.go:271-276`; `internal/infra/packread/cache.go:66-79`.
    - **Fix:** call `bases.dropPack(p)` next to `closePack`; grow inflate buffers only up to the declared size, or count `cap`.

47. **low — Other avoidable costs**
    - **Location:**
      - `internal/app/integrity/verify_service.go:195-198`, `:219`, `:130-137`: an outcome is kept and sorted for every valid stream.
      - `internal/app/stats/diff_service.go:60-63`, `:93-100`, `:118-143`: the shared history is walked twice.
      - `internal/infra/gitrepo/sync_tree.go:35-38`, `:59-67`: the tree cache is unbounded.
      - `internal/infra/gitrepo/sync_durability.go:27-50`: replay flushes every loose object and ignores the durability mode.
      - `internal/cli/cmd_stats.go:145-210`: one unbuffered write per output line.
      - `internal/cli/cmd_serve.go:598-604`, `:625-648`: the index write-through runs the CLI again and parses its own output, with no backoff after failures.
      - `internal/infra/backupfile/files.go:64`: multi-GB staging in the system temp directory.
    - **Fix:** keep only outcomes with issues; fold common history once; bound the cache; route replay flushes through `rt.durability`; buffer output; call `IndexSync` directly; stage next to the output or target.

48. **low — Smaller structure issues**
    - **Location:**
      - History mode decided in two layers: `internal/app/doc/service.go:103`, `:136-138` and `internal/infra/gitrepo/tx_store.go:228-230`, `:343`.
      - Up to 11 positional ports in inconsistent order: `internal/app/doc/patch_service.go:27`, `internal/app/doc/delete_service.go:22`, `internal/app/doc/revert_service.go:28`, `internal/app/maintenance/snapshot_service.go:91`; a 10-method port: `internal/app/maintenance/ports_run.go:15-48`.
      - Adapter logic in composition roots: `internal/wire/repository.go:62-127`; `pkg/ledgerdbsdk/index.go:295-313`, which writes SQL against the sidecar's schema.
      - The CLI hands a driven port to a use case: `internal/cli/deps.go:120-123`, `internal/cli/cmd_collection.go:56`, `:68`.
      - `internal/cli/cmd_schema_scaffold.go:101-118`: a use case in the CLI, with a check-then-write race.
      - Two ways to make a path absolute: `internal/app/dr/ports.go:127-130`.
      - A truncate plan not bound to the commit it was computed on, recording less than its docs say, with an ignored `opts` argument: `internal/app/dr/truncate.go:103-120`, `internal/infra/gitrepo/truncate.go:50`, `:170-191`.
    - **Fix:**
      - Carry the mode in `TxWrite`.
      - Use a named `Ports` struct for the constructors.
      - Move adapter logic into gitrepo and sqliteindex.
      - Wire the policy store in `internal/wire`.
      - Use `O_EXCL` in scaffold.
      - Keep one way to make paths absolute.
      - Bind the plan to its base commit.

49. **low — Pinned behaviour that looks like a bug (report only, keep the pins)**
    - **Location:**
      - `internal/infra/txv3/codec.go:99`: partial bytes returned with an error; invalid UTF-8 classed as an internal error.
      - `internal/app/collection/indexes.go:24-45`: a bare JSON object is accepted as the comma-separated form.
      - `internal/app/dr/archive.go:87-90`: backup can write an archive its own restore refuses.
      - `internal/app/doc/errors.go:37-39`: the wrong text for a duplicated tx id.
      - `internal/app/index/service.go:232-242`, `:140-147`: a reset that is not reported.
      - `internal/cli/root.go:241-243`, `:269-276`: `LEDGERDB_GIT_SIGN_KEY` beats `--sign=false`, and `LEDGERDB_AUTO_SYNC=off` means on.
      - `internal/infra/jsonpatch/patcher.go:60-65`: no limit on how much `copy` operations can grow a document.
      - `internal/infra/txv3/codec.go:99`: protobuf-go's deterministic output is not guaranteed stable across versions.
    - **Fix:** warn on stderr where a pin forbids a change; add opt-in strictness; consider a fixed-order `protowire` encoder.

50. **low — Defects in tools, benchmarks and the example**
    - **Location:** `bench/snapshot_test.go:33-37`, `:80-102` (repeats the CLI's wiring and carries a TODO); `bench/scale/generate_test.go:85-99`, `:129-244` (comment does not match the table; `git fast-import` is not killed on error); `bench/scale/scale_test.go:493-525` (the reset leaves LedgerDB's packs); `tools/release/tools.go`; `tests/sdk_example/main.go` (compiled, never run).
    - **Fix:** build the benchmark from `core`; kill and wait on error paths; reset with `git repack -a -d`; use the go.mod `tool` directive; turn the example into an `ExampleOpen` in the SDK package.

51. **low — Duplicated golden-API test**
    - **Location:** `pkg/ledgerdb/api_characterization_test.go:43-66` and `pkg/ledgerdbsdk/api_characterization_test.go:88-111`.
    - **Fix:** add an `apirender.Check` helper and call it from both.

### Decisions

The working log of the round, in the order its packages were integrated.
"The main agent" is the session that planned the round, gave each package to
an agent working in a checkout of its own, and integrated their commits; "the
owner" and "the user" are the maintainer. Hashes that are not on the branch
are those of an agent's commit before it was cherry-picked. Measurements are
of binaries built with the release flags, on one macOS arm64 machine, in
instructions retired per process unless a unit is given.

#### Behaviour changes in defect cases, and other deviations

- R2-4, C21: the audit log loses only the batch a failed write held and keeps writing later records; errors nobody receives go to AuditOptions.OnError; Close always closes the file and joins both errors. One characterization assertion pinned the defect itself (TestCharAuditWriteErrorsSurfaceOnFlushAndClose): a second Close returned the destination's error again; it now returns nil.
- R2-4, C49: TxV3 is encoded with protowire in protobuf-go's field order; byte-identical on every golden and characterization vector and on 9.69 million differential fuzz inputs against proto.Marshal (deterministic). Encode is about 3x faster with 1 allocation instead of 2-3.
- R2-4, C36: build info parsed once per process (851 ns and 7 allocations per command tree before, 15 ns and 0 after).
- R2-4, C35: benchgate rejects out-of-range -alpha, thresholds and -min-samples (usage, exit 2); valid flag sets print byte-identical reports.
- R2-4, C50: tools/release pins the SBOM generator with a go.mod tool directive; Dependabot gets an entry for it that allows indirect requirements (8c7b5b4).
- R2-1, A5: with the working directory removed (Linux), a relative --repo now fails in the pre-run with "resolve repo path: <cause>" (exit 1) for every command; before, the text depended on the layer that resolved first. No test pins it; it cannot happen on macOS.
- R2-1, A5: an SDK client stays on the repository its New resolved even when the program later changes directory; before, each call re-resolved a relative path against the new directory while the format stayed the one New had read (two repositories mixed: a defect case).
- R2-1, A21: the index sync is timed through its clock port; 0bb148e wires platform.MonotonicClock so durations keep Go's monotonic reading (RealClock's UTC times carry none).

- R2-3, C46: the pack reader drops the cached bases of a pack it finds deleted (they stayed until evicted); objects above 4 MiB hold exactly their size (up to twice before) and the base cache counts capacities. No characterization assertion changed; packread coverage 85.9% -> 96.0%.

- R2-4b, C36: the CLI binary links no Prometheus package; the telemetry adapter implements its collectors and the /metrics exposition (text 0.0.4, delimited protobuf, gzip, promhttp's negotiation, promhttp_metric_handler_errors_total) and answers byte for byte as promhttp did (differential tests against client_golang). Release build: `ledgerdb version` -0.46 ms, `doc get` -0.45 ms, peak RSS -1.0 MiB per process (CLI benchmarks -4.8 to -6.4%, p=0.000), 209 -> 199 package inits, about 3,110 -> 2,559 allocations at start. Metrics updates 10-49% faster, scrapes 56-72% faster.

- R2-4b (defect found while implementing C36): a collection name or sync-error reason that is not valid UTF-8 (the domain accepts such names) made the metrics observer panic, as client_golang did, and killed `index watch --metrics`. Each run of invalid bytes in a label value now becomes U+FFFD; valid label values and every valid-UTF-8 output are byte-identical. The test that pinned the panic (added with C36, not a characterization test) now pins the valid series.

- R2-T0 (not a review item; gate time): 144 of the 236 tests of internal/infra/gitrepo, and the sub-tests of 10 of them, run in parallel; the 92 that set the environment, the working directory or a shared hook of the test runtime stay serial. No assertion, input or name changed (go test -list: 241 names before and after). The parallel part takes 41-105 s instead of 122-283 s; the serial part (200-474 s, by load) is what remains, because the adapter's git subprocesses take their settings only from the process environment. Seen once under load, in a serial test the package did not change: TestCompactionRunsAlongsideWriters ran out of its 20 retries ("ref is locked by another writer"); the start commit passed it 10 times in a row afterwards. Watch it in R2-6b (compaction).

- Windows (not a review item; CI of PR #166): five tests written during the refactor pinned Unix-only results (a path below a regular file is ENOTDIR on Unix and "path not found", read as fs.ErrNotExist, on Windows; git count-objects reports loose sizes as apparent KiB on Windows). 5987942 makes each pin the exact Windows result (TestCharMigrationsDirectory, TestMigrationFilesList, TestTargetStatesAndUndo, TestReaderRefresh) and adds a Windows-only scrub rule for size_bytes next to a non-zero loose_objects in the CLI transcripts; Unix assertions unchanged. The code behaves on Windows as main does.

- R2-2, C20 (defect fix): a new collection whose table name collides, ignoring case, with an existing object or a registry entry gets collection_<name>_<8 hex>, recorded in collection_registry; non-colliding names and every existing sidecar keep their exact names and DDL. Two characterization assertions pinned the defect itself and changed, renamed to match: TestCharCollectionsThatDifferOnlyInCaseShareOneTable -> ...GetTheirOwnTables (before: Users got collection_Users, the physical table of users; its index failed with "already exists"; each collection read the other's rows; after: Users gets collection_Users_b51f51ad with its own index and rows), TestCharCollectionNamedRegistryHitsTheRegistryTable -> ...GetsATableOfItsOwn (before: the collection was given the registry table itself, upsert, read and Reset failed; after: collection_registry_2562a6ce works through the whole API). Follow-up: the SDK's GetIndexed still derives the table name by hand, so it must read through Store.ReadDoc (R2-5b, A3) before any release.
- R2-2, B5/C19 (defect fixes): one percent-encoded open for existing sidecars (OpenExisting: mode=rw, the busy timeout, query_only for reads); a path with ? or # opens the right file; maintenance never creates a sidecar deleted after its existence check. Deviations: doctor's probe uses mode=rw + query_only(1), not mode=ro (mode=ro leaves -wal/-shm files on a closed WAL sidecar, which today's probe does not); the Store's own open string keeps its pinned text (TestCharConnectionSettings, TestCharOpenPathRules), with the shared busy-timeout constant; sqlitemaint still refuses ? in paths (pinned) and sqlitemaint.New stays (callers in wire/core and a CLI test), returning the zero value.
- R2-2, C13: the per-table upsert is prepared once per transaction, at its 5th call (a delete is an upsert; preparing earlier cost allocations on small transactions); IndexSync/full -29% time, -15.3% B/op, -10.3% allocs; incremental unchanged.

- R2-5a (contracts): no visible change but these. migrate apply no longer writes a temporary schema file (C31), so it no longer fails when the temporary directory is unusable; the subtest that expected "create temp schema" now checks the apply and its manifest write. The With*/Set* mutators went (A13): TestCharWritesRecordTheSchemaVersion checks that each constructor keeps its validator instead of the receiver the mutator returned. TestServiceRequiresSchemaPath moved with its check to the CLI (TestApplySchemaRequiresSchemaPath); the filesystem characterization tests of the schema source moved to internal/cli/schema_file_test.go. One ULID generator per process, safe for concurrent use (C14). ErrDocNotFound and ErrInvalidCollectionName moved to the domain with their texts (A23, A16); doc.ErrPatchUnsupported and index.ErrPatchUnsupported stay two (the CLI maps them to exit codes 1 and 2). Left to later packages: the detected-format types and the wire shim (A22, R2-5b), sync's copy of the next-transaction rule and its replayLocal struct (B6, B10, R2-7), the "sqlite path required" sentinel declared three times (R2-5b fold), the 10-method RepoMaintainer port (R2-10). MigrationFiles.WithSchemaFile stays, dead but pinned by its own test.

- Performance, main vs dcbb2b8 on this machine (8 rounds): one flagged result, GetSharded B/op +21.7% and allocs +9.6%, is a fixture artifact: each side seeds its own fixture, and the seeding left 9 packs on main's and 17 on the head's (background compaction races the seed). Run on the same fixture, the head allocates less than main (68.3 vs 68.7 KiB on main's fixture, 83.4 vs 83.8 KiB on the head's); CI's gate (main 83.4 KiB, head 82.9 KiB) agrees. Everything else: allocations down 1-50% on every write and read benchmark, CLI peak RSS -2.2% (get) and -4.8% (put), geomean time -31% (noisy).

- Performance, main (263a216) vs 0210fff, pull request #170: CI's gate found no significant regression (geomean -2.95%, IndexSync/full -50% time, -15% B/op, -10% allocs) and tagged three rows below its limit. GetFlat time +2.31% (p=0.050, spread 11-12%) and GetFallback snapshot-at=990 B/op +2 bytes with equal allocs did not reproduce in 16 and 10 interleaved local rounds (p=0.75, p=0.58; allocations equal). CLIDocGet peak RSS +0.34% on CI (+57 KiB) and +0.22% locally is real and is not memory the process allocates: a diagnostic build shows equal mallocs (5,682 vs 5,683), bytes (947.9 vs 948.1 KB), stacks and anonymous memory, and 200-250 KiB more file-backed pages of the executable; relinking one source with eight random function orders moves that part by up to 1 MiB, and over those eight the two revisions average 15,296 and 15,272 KiB. It is where the linker places the functions, which any change to the binary moves.

- R2-5b (33b99cd; e1f7040 on top, by the main agent). Defect fixes a caller can see: the SDK's GetIndexed reads the table the registry gives its collection (two collections whose names differ only in case each read their own rows: TestGetIndexedReadsTheTableOfItsOwnCollection); an SDK index sync reads the collection's index specs as the CLI's does, so it builds the declared indexes and refreshes the violations its result reports, and a malformed indexes.json now fails it as it fails the CLI's (TestSyncIndexBuildsDeclaredIndexesAndCountsViolations). Cancellation only: OpenIndex with an ended context returns the pinned "ping sqlite: context canceled" without creating the sidecar first; a context that ends during the schema check stops the open; migrate and repair manifest honour the context in more steps. New error text, for a new case: ReadDoc says "sqlite index is being rebuilt: the table of the collection kept changing" when the registry changed between each of four attempts.
- R2-5b, deviations. core.OpenSidecar is deleted, not given a context (C40 lists it as a forwarder; its callers call sqliteindex.OpenWithOptions with a context). Store.ReadDoc was rewritten, not only called: R2-2's two statements made GetIndexed 58% slower and could return the other collection's row when the sidecar was rebuilt between them; one prepared statement per collection now reads the row and asks the registry in one snapshot (GetIndexed 9.97 -> 4.99 us, 43 -> 41 allocs, ad hoc benchmark). Two forwarders of C40 stay because tests pin them: cli.spinnerEnabled (TestCharacterizationColors) and maintenance.GCService.GC (four tests pin its path check, trim and error pass-through). The CLI keeps its three flag-worded input rules (--batch-docs, --exit-after-errors, --workers): they have no sentinel. Sync and Run do not call Validate: tests pin zero as the default.
- R2-5b, A19/B26/C40 (the root's process): the reviews ask to embed *core.Process and accept one allocation per process; the speed rule allows no allocation on CLI start-up. e1f7040 embeds core.Process by value, initialized in place by core.InitProcess: no conversion, no forwarder, and a one-shot doc get mallocs what it did before the package (5,886 = 5,886; with the pointer 5,887). Value receivers on wire.Process (also no allocation) were measured by the agent at +36.7 KiB of binary and refused for that.
- R2-5b, costs measured: binary +37,984 bytes (+0.12%: the interface types of the CLI ports and the value-receiver wrappers of core.Repo; no use-case method newly reachable); doc put 66 fewer mallocs per process; BenchmarkIndexSync/incremental +16 allocs per sync (2,380 -> 2,396) and about +3% time, the price of reading the specs in the SDK's sync (one failed open of indexes.json per collection and the prune DELETE with no spec). Not accepted: R2-10 has to bring it back to the figures of d2db99d (in its prompt), and what cannot be removed goes to the user as a decision.
- Found by R2-5b, assigned: ReadDoc of a collection the registry does not know, spelled in another case than a registered one, reads the other's table (pinned as found by TestReadDocOfOddNames): R2-10 fixes it. The archtest import rule does not refuse pkg/ledgerdbsdk -> internal/cli (only the cobra link test catches it): R2-9. The bench gate seeds one fixture per side, and the two can end with 22 and 5 packs, faking a 25% difference: R2-12 makes the fixtures deterministic.

- R2-8 (752fdcc, the SDK). Defect fixes a caller can see, each with a test that fails on e1f7040: Close leaves no watch behind (a StartIndexWatch racing it could leave one syncing a closed sidecar: TestCloseLeavesNoWatchBehind); every StopIndexWatch and Close returns after the loop ended, and a StartIndexWatch during another goroutine's stop gets ErrWatchRunning instead of starting a second loop (TestEveryStopperWaitsForTheEndOfTheLoop); racing OpenIndex calls keep one handle (TestConcurrentOpenIndexKeepsOneHandle); QueryPaginated pages a query that ends in a `--` comment (every cursor returned the first page), accepts ORDER BY split by a newline or several spaces, refuses a limit above MaxInt32 with ErrInvalidCursor wrapped (MaxInt panicked in makeslice) and takes memory for its rows, not its limit (a limit of 1<<24 on 3 rows allocated 134 MB); a zero SyncConflictError no longer panics in Error. Consequences: a query ending in `; -- comment` now gets SQLite's syntax error instead of the first page for every cursor; "order by" inside a longer word ('reorder by', 'order bytes') no longer passes for an ORDER BY, so such a query without one gets ErrMissingOrderBy (the word boundaries of the pattern C25 gives; no query with a real ORDER BY is refused); WatchResults and WatchErrors return the stopping watch's channel until its loop ends.
- R2-8, C25 in part (refused part): LIMIT and OFFSET are not bound as arguments. The driver ignores surplus arguments and reports a missing one by its index, so binding them changes the page of a call that passes unused arguments and the text of the too-few-arguments error; rows and errors of existing calls are frozen. The clause goes on its own line with the two integers formatted in, which is what closes the `--` hole (TestQueryPaginatedBindsTheArgumentsAsQueryDoes pins both behaviours).
- R2-8, others: the process of the SDK is lazy (sync.OnceValue) and switches background compaction on once, when made (no test: nothing exported observes the switch). tests/sdk_example/main.go moved into ExampleOpen with an Output line, which go test runs; it makes its own repository instead of reading LEDGERDB_REPO, prints the length of the transaction id, and reads the watch's first report before SyncIndex. runWatchLoop and retryDelay are gone: the SDK runs indexapp.WatchLoop; TestWatchRetryDelay keeps its table and reads the waits from the real loop on synctest's clock. Left as found, not in C22: a second concurrent Close can return before the first has closed the sidecar.

- R2-6a (8acc877, the git adapter's core). Defect fixes a caller can see, each with a test: with GIT_DIR (or its kin) exported, bundle, restore, count-objects, gc, truncate and signed commits act on their own repository (they acted on the other one, or failed); a git ended by its context reports the context's error, not "signal: killed"; db.yaml, schema.json and indexes.json are replaced (temporary file, fsync, rename, directory fsync) instead of rewritten in place; under full durability a failed flush after the ref rename is returned as "update main ref: write committed, durability unknown: ..." (it was dropped), matching no retryable sentinel; clone flushes what it wrote ("sync cloned repo: ..."); truncate flushes its plan commit before its branch ("sync plan commit: ..."); a stale ref lock is taken over by one writer at a time, and a writer whose lock was taken over fails with a retryable "ref lock was taken over as stale"; no token goes over plain http except to loopback, and GITHUB_TOKEN/GH_TOKEN go only to GitHub hosts (github.com, its subdomains, *.ghe.com, GITHUB_SERVER_URL, GH_HOST); a signed replay keeps the original author, date and committer identity; push names the commit it publishes and moves the tracking ref itself by compare-and-swap, with a reflog line.
- R2-6a, characterization assertions that pinned the leak (TestCharacterizationRemoteCredentialsFromEnvironment): "GH_TOKEN alone", "GITHUB_TOKEN before GH_TOKEN" and "a blank LEDGERDB_GIT_TOKEN is skipped" expected the GitHub token on https://example.com and now expect it on https://github.com (example.com gets none); "plain http gets the token too" expected deploy:<token> and now expects none.
- R2-6a, deviations: the atomic writer lives in internal/platform (WriteFileAtomic, SyncDir), returning the step that failed so each caller keeps its error text; the ref transaction keeps its lock file open and checks that the lock is still its own only once the update is 15 s old (half the stale age), because an unconditional check costs two system calls and two allocations per write; the push through a remote without fetch refspecs made go-git stop moving the tracking ref, so pushMain moves it (the tracking-ref part of C26, which sync was to take; sync's advanceTrackingRef is now a no-op for R2-7 to remove); hashBytes is gone, not kept as a forwarder. Lines outside its files: sync.go (2), sync_fetch.go (1), sync_replay.go (4) and the test helpers of the sync tests, for the runtime and the commit identity.
- R2-6a, follow-up 887be53 (asked by the main agent, so that only the defects change). (1) db.yaml, schema.json and indexes.json, which were written in place, go through platform.OverwriteFileAtomic: an existing file keeps its mode, a symbolic link stays and its target is replaced, a file that cannot be opened for writing fails with that open's error before anything is written, and errors name the caller's path; what stays different is the fix itself (the directory must be writable, other hard links keep the old content, the new file belongs to the process's user). The policy file, the maintenance record and the repair path keep WriteFileAtomic, their fixed modes and their old temporary-file names. (2) Error texts back to those of e1f7040: stderr quoted whole except in the maintenance calls, which cut at 8 KiB as before; `git version: <err>: <stderr>`; push, fetch and clone with an ended context return the context's error itself; Push of a main that does not read pushes by branch name again; temporary-file names in write errors (the random part of db.yaml.tmp-<n> is now decimal, not 12 hex digits). Kept: `close ref lock` surfaces at commit, and a git killed while running reports the context. (3) 28 tests in which go-git starts its own upload-pack or receive-pack set the process environment again and run in series (the 7 characterization sync tests, the clone fallback test, 4 concurrency and 16 sync tests), as do 4 tests the package added; 35 stay parallel. Verified by the agent with a poisoned global and system git configuration: the set of tests that fail under it is the same, by name, as at e1f7040 (40 and 42, tests that keep the machine's configuration by design).
- R2-6a, numbers: gitrepo's tests under -race 94.9 s -> 61.9 s alone (35 tests newly parallel); writes and reads equal in 8 interleaved rounds on one fixture (allocations equal; PatchFlat/amend -0.26% allocs); binary +2,544 bytes. Slower by design, outside the gate: clone, truncate, schema and manifest writes now fsync.

- R2-6a, cold commands (found by the main agent timing the CLI, e1f7040 against 887be53, p50 of 30 alternating runs on fresh repositories, macOS): init 9.1 -> 21.4 ms, collection apply with a schema and indexes 9.5 -> 36.1 ms, at every durability level, and a file:// clone of 1,000 documents 545 -> 595 ms under full; doc put, get and patch equal. Cause: each replaced configuration file cost a device flush of the file and one of its directory, and clone flushed what it wrote; before, these writes flushed nothing. The speed invariant forbids it, so a second follow-up removes every flush the package added to a path that had none (the atomic replace stays: it is what closes the torn file when the process dies), and the flush parts of A7/B11/C10 (configuration files, clone, truncate's plan commit) are refused under the speed invariant and go to the user as a decision, with their cost.

- R2-6a, second follow-up (ff759b1): every flush the package added to a path that had none is gone, and each writer performs exactly the flushes it performed before (db.yaml as init and migrate write it, schema.json, indexes.json: none; policy.json: its file; the maintenance record and the repaired or cloned db.yaml: file, then directory); clone and truncate flush what they flushed before. The two tests that pinned the withdrawn flushes (TestCloneFlushesWhatItWrote, TestTruncateFlushesThePlanCommitBeforeItsBranch, both added by this package, pinning behaviour that never left the branch) went with them; five tests pin the flushes of each write instead (init, collection apply and migrate apply flush nothing at any durability). Found by the timing and fixed: naming the git directory made git take a go-git repository as non-bare (its configuration declares no format version), so `maintenance gc` stopped writing its bitmap and a bundle took 2 ms longer.
- R2-6a, timing of e1f7040 against ff759b1 (50 alternating runs, full and relaxed, 19 commands): equal within noise except two rows, which pay the rename of the atomic replace itself: migrate apply of 2 migrations +0.55 ms (+5.5%) and collection apply over an existing collection +0.3 to +0.4 ms (+3 to +4%); a replaced file costs about 0.12 ms more than a file rewritten in place (APFS). A third follow-up makes a rewrite that changes nothing write nothing; what remains goes to the user.
- R2-6a, security (found by the agent's note, confirmed by the main agent with git 2.39.5 in a container): naming the git directory (--git-dir) switches off git's ownership check (safe.directory): since the package, every git the adapter starts worked on a repository another user owns and read its configuration; before, those calls used discovery and git refused ("detected dubious ownership"). The third follow-up pins git with an absolute -C and GIT_CEILING_DIRECTORIES at the parent directory instead (the ownership check stays and an enclosing repository is not used: both verified in the container). The maintenance calls named their git directory before the refactor and still do: a pre-existing gap, reported.
- For the user (flush decisions, measured on macOS, one device flush is about 6 ms): (1) flushing db.yaml, schema.json and indexes.json would make init 9.4 -> 20.9 ms, collection apply with a schema 10.0 -> 22.5 ms, with indexes too 10.1 -> 36.3 ms, migrate apply of 2 migrations 12.0 -> 84.5 ms; without it a power loss can leave such a file old, new or empty, and an empty db.yaml makes `doc get` of an existing document answer not_found and a put go into a flat stream of a sharded repository (so before the refactor too). (2) flushing a clone: 443 -> 458 ms per 1,000 documents; without it a clone that reported success may be torn after a power loss and must be cloned again. (3) flushing truncate's plan commit before its branch: 117.7 -> 124.7 ms; without it a power loss after `truncate --yes` can leave the branch ledgerdb-truncated-<utc> naming a commit that is not on disk, at every durability level; then backup and `maintenance gc` fail with "bad object" until the branch is deleted, while reads, writes, doctor and integrity verify keep working.

- R2-6a is ONE commit on the branch, 75ebcfe: the package and its three follow-ups (named 8acc877, 887be53, ff759b1 and dcff394 in the entries above, before they were joined; the tree is the same). Third follow-up: the runner pins git with an absolute -C and GIT_CEILING_DIRECTORIES at the parent of the directory as the kernel names it (a symbolic link as the last element, another letter case on a case-insensitive volume and the file-system root are tested), names no git directory, so git's ownership check and its own bare-or-not decision are those of before; maintenance's five calls (pack-refs, reflog expire, repack, prune, fsck) get exactly their old command line, which names the git directory and so never had the ownership check (pinned as found: on a repository git takes as another user's, `maintenance run` runs and executes its reference-transaction hook; pre-existing, reported to the user). TestGitRefusesARepositoryAnotherUserOwns (git's GIT_TEST_ASSUME_DIFFERENT_OWNER through the runtime's environment) fails on the previous follow-up and passes; both it and the ceiling test pass on Linux with git 2.39.5 (run by the main agent in a container: 261 tests of the package pass there). A rewrite of db.yaml, schema.json or indexes.json with the bytes the file already holds writes nothing (the modification time does not move; nothing reads it: the schema cache keys on the hash of the schema bytes).
- R2-6a, final timing against the commit before (50 alternating runs, full and relaxed): every command equal within noise but the rows that pay the rename: migrate apply of 2 migrations +0.47 to +0.51 ms (+5%), collection apply that changes both files +0.3 ms (+3%), collection apply creating both +0.14 ms, init +0.07 ms; collection apply that changes nothing -0.13 to -0.18 ms. About 0.07 ms per new file and 0.15 ms per file replaced with other bytes. Not accepted by the rule as it stands: the user decides between the rename and the torn-file window.

- Cold commands against the last release, measured by the main agent on 2026-12-29 with the release build flags (CGO_ENABLED=0, -trimpath, -s -w), 12 to 25 interleaved rounds, instructions retired per process (macOS /usr/bin/time -l; stable to about 0.2%, where wall time on this shared machine is not): main (0bf8a0a) runs every one of 21 CLI commands with 2.4% to 3.6% fewer instructions than v0.3.2 (backup 11.8% fewer) and about 0.5 MiB less memory footprint per process (version 6,801 -> 6,273 KiB): the refactor of round 1 alone cost +1.2% (65cf2b7 against 1f2d940), and serving metrics without client_golang gave back 4.5%. The branch at 75ebcfe against main: equal within 0.3% on the reads and the document writes; init +1.4%, collection apply creating its files +1.9%, changing them +4.4%, unchanged -0.3%, maintenance run +1.3%, restore +1.1%, clone and backup +0.7%: the rename of the atomic writes and, per git process, the filtered environment and the ceiling. Against the release every command of the branch is still below it, except a collection apply that changes both files (+1.8%).
- A measuring trap, recorded so it is not fallen into again: a native macOS build (cgo on) of a commit before 0a9c89d is linked by the system linker (client_golang has one cgo file for darwin) and gets chained fixups; from 0a9c89d on the Go linker links it and dyld rebases every data page at start (+17% instructions, +1.2 MiB footprint in `version`). Release binaries are built with CGO_ENABLED=0 on both sides and do not have this difference; compare binaries built with the release flags only.

- R2-10 (b555cae, the use cases and the sidecar). Defect fixes a caller can see, each with a test (most seen failing on the start commit): two overlapping index syncs apply each commit once (the recorded state is a precondition inside the SQLite transaction; the loser rolls back and starts again, and after four lost passes fails with "update index state: index state changed by another sync"); an interrupted state sync records the tree it diffed from and no commit, so a later history sync applies nothing twice; `Reset: true` is carried into the result when the state path reset and the history path rebuilt; ReadDoc never reads another collection's table (a name in another letter case, or equal to another collection's suffixed table, fails as a collection without a table does); integrity verify reports a stream filed under another document's name or mixing two documents (new issue code stream_mismatch); a verify worker's panic becomes an error (ErrWorkerPanic) instead of killing the process; a maintenance step that fails and an unlock that fails are both reported, and a panicking step releases the lock; doctor returns the context's error instead of grading a cancellation as damage, and advises `repair manifest` only for an ambiguous format; a put into a collection named as git's own directory (.git, .GIT, git~1, ".git." and their kin) is refused with ErrInvalidCollectionName (it succeeded, could never be read back and broke verify and stats for the whole repository).
- R2-10, characterization assertions that pinned a defect and changed (12): the state recorded after an interrupted or lost state sync ({c0,s0} -> {"",s0} and its kin in TestSyncServiceStateModeConvergesAfterCrashBetweenBatches, TestCharSyncStateCallSequence, TestCharSyncStateResetRules twice, TestCharSyncStateBatchRules twice, TestCharSyncStateModeEdges twice, and one assertion of gitrepo's TestIndexSyncStreamsLargeStateAndRecoversFromACrash); TestReadDocOfOddNames (the row of `plain` for "PLAIN" -> the no-table error); TestCharRunUnlockErrors (the step's error alone -> both joined); TestCharManifestCheck "format port fails" (loses the repair advice); TestCharDiffResult and TestCharDiffErrors (a shared commit read twice -> once).
- R2-10, the index sync regression of R2-5b is gone: BenchmarkIndexSync/incremental 2,379 allocs at d2db99d, 2,394 at the start, 2,377 now, time at parity; full 68.79k -> 67.82k. What remains of the SDK's spec read is one failed open of indexes.json per collection per sync (2 us, 3 allocations), paid for by cheaper state statements; the sidecar does nothing with an empty answer once its Store has synced the collection (a new Store, so every one-shot CLI process, still prunes once, as the CLI always did).
- R2-10, not done, each for an invariant: the maintenance record before the unlock (four characterization tests pin its content and the call order); the stats diff for reversed or diverged refs (pinned call order, or every record in memory); a resumed log page does not prove its anchor is on the head chain (O(offset) reads per page on a hot path; pinned as found by TestCharLogPageResumedOffTheHeadChain); two files of one content still answer ErrDuplicateHash on the full read (pinned output; TestCharLogOverTwoFilesOfOneContent); the shared get/patch prologue (it cost `get` 6 to 9 ns); removing the SHA-256 of the state entry (six tests pin StateTxHash/StateTx); skipping the canonicalization of stored snapshots (cannot be shown for transactions LedgerDB did not write); a second sentinel for revert (identity is pinned).
- R2-10, sent back (measured by the main agent): a revert by tx id read the whole stream to prove the id unique: on a stream of 800 transactions with a snapshot, 93.1 M -> 148.3 M instructions and 13.4 -> 18.7 ms. The speed invariant refuses it: the lazy resolution comes back, the divergence is pinned as found, and a test pins the number of blob reads of each document use case on a stream with a snapshot. Integrity verify pays +0.4% instructions on 1,000 documents for the membership check, which stays (it is the fix); against v0.3.2 verify is still 0.8% below.

- Decisions of the user, 2026-12-29, on the costs the fixes of this round carry: a clone is not flushed (refused part of C10: nothing is lost that the remote does not have, and it costs 15 to 50 ms per 1,000 documents); truncate flushes its plan commit before its branch (accepted: about 7 ms on `truncate --yes`; without it a power loss can leave ledgerdb-truncated-<utc> naming a commit that is not on disk); the atomic replace of db.yaml, schema.json and indexes.json stays, with the 0.07 to 0.15 ms per file its rename costs; `maintenance run`'s five git calls get git's ownership check, in a pull request of its own, with no changelog entry; a revert by tx id keeps its lazy resolution (the duplicate check over the whole stream is refused: +56% instructions on a stream of 800 transactions with a snapshot). Then decided too: db.yaml, schema.json and indexes.json are flushed as the durability level says (file and directory under full, written out under ordered, nothing under relaxed; a rewrite that changes nothing writes nothing), accepted for its price on rarely used commands (init about +12 ms; a collection apply that changes its files and a migration somewhat more).

- R2-10 is ONE commit on the branch, 012b8db (b555cae and its follow-up joined; the tree is the same). The follow-up: a revert by tx id resolves lazily again, exactly as before the package (800 transactions with a snapshot: 93.5 M instructions, against 148.4 M with the whole-stream check and 95.9 M in v0.3.2; verified by the main agent's own script); TestRevertByTxIDSeesEveryTransaction, which the package had added for the withdrawn behaviour, became TestCharRevertByTxIDTakesTheFirstMatchOfTheWalk and passes on the start commit too. TestUseCasesReadOnlyWhatTheyNeed pins the transactions each document use case reads on a stream of 407 with a snapshot (get 6, patch 6, delete 1, revert by hash or id 6, first log page 3, resumed page 4; 1 with a state entry for get and patch), equal to the start commit. The membership check of verify costs a stream of one transaction 940 instructions (one SHA-256, no allocation; it was 1,870 and one allocation in the first version): plain verify of 1,000 documents +0.4% instructions, deep +0.3%.
- R2-10, statement counts against the start commit (a counting SQL driver on a real repository): a steady index sync runs one statement fewer (after one put 6 -> 5); a state sync of more than one batch (above 2,000 documents or 32 MiB) runs one UPDATE of the state row per batch that is not the last (4,100 documents: 4,110 -> 4,112 statements, allocations 273.2k -> 269.1k, time equal): that is the precondition of C4, without which a batch could write older rows over those of a sync that committed in between. Diff reads a shared commit once when the second ref holds the first's history (ancestor..main: 44% fewer instructions).

- Pull request #171 (the first batch: 33b99cd, e1f7040, 752fdcc, 75ebcfe, 012b8db) failed one test on Windows, TestRefUpdateLeavesALockThatIsNoLongerItsOwn: R2-6a keeps the ref lock file open until the ref moves, and Windows refuses to remove an open file, so a stale lock could not be taken over there while its writer lived (a writer that hung would block every other one, which it did not before). 3818e69 (the main agent): on Windows the update closes its lock once written, as before the package, and later knows it by its content (the next value it wrote; another writer's lock holds another commit's hash, or nothing yet); elsewhere the open file is compared by identity as R2-6a made it. The transaction keeps its 224 bytes and a write that is not old makes the same system calls on every platform. TestRefUpdateKnowsAClosedLockByItsContent pins the content rule on every platform.
- Maintenance ownership check (decision of the user; a pull request of its own; the R2-6a agent's commit, 1205308 on the integration branch): `maintenance run`'s five git commands go through the runner like every other git (discovery under the ceiling), so git refuses a repository another user owns ("maintenance pack-refs: git pack-refs: exit status 128: fatal: detected dubious ownership ...") and runs none of its hooks. What maintenance leaves on disk is unchanged: asNamedGitDir keeps git's view of each kind of repository (one go-git made is a checkout of its own directory to a git handed its git directory, and bare to discovery; `-c core.bare=false`, which the main agent had suggested, is NOT equivalent: it would flip repositories git itself made); every file under the git directory, the output and the exit code match the previous binary for run, --full, --fsck and --full --fsck on both kinds, and each of the five commands alone, prune and the four repack variants included. Speed: no difference in 50 alternating runs; 0.04% to 1.08% fewer instructions (the ceiling, the configuration and git's path are found once per run). The one difference: what a hook of the repository sees (GIT_DIR is "." instead of the absolute path; GIT_CEILING_DIRECTORIES, GIT_IMPLICIT_WORK_TREE=0 and, for a go-git repository, GIT_WORK_TREE=. are set).
- Configuration flush by durability (decision of the user; the R2-6a agent's commit, 621580e on the integration branch): db.yaml as init and migrate apply write it, schema.json, indexes.json and, under full, policy.json's directory. Full uses the protocol of a document write (write each file out, one barrier, rename, one device flush through the directory): ONE device flush per store call, not one per file and directory. Measured (release-flag binaries, 50 alternating runs): init +9.9 ms under full and +1.2 under ordered; collection apply creating its files +8.3 and +1.4; changing both +9.1 and +1.8; with --enforce-schema +12.0 and +3.0; migrate apply of 2 migrations +33.7 and +5.2; unchanged apply, every relaxed row and the document controls equal. The main agent's own session measurement agrees (init 10.4 -> 17.7 ms, collection apply 11.2 -> 20.3, unchanged equal). Consequences: `init`, `collection apply` and `migrate apply` now refuse a durability that does not exist, as a document write does (`init --durability <typo>` used to succeed, ignoring the flag); when the second file of a WriteSchema cannot be staged, the first is no longer replaced; internal/cli's tests take about 1 s longer (67 configuration writes at the default level, each a real device flush): for the CLI package to settle; five SDK test fixtures write their configuration at relaxed. Not measured: Linux and Windows, where a write-out is an fsync that flushes the device (ordered costs one flush per changed file there, as for documents).

- R2-7 (ddc8aca on the branch, sync becomes a use case: internal/app/remote owns the passes, the backoff, the conflict policy and the write-then-sync rule; the git adapter implements its two ports). Defect fixes a caller can see, each with a test: a CLI document write whose sync failed after the commit reports `retryable: false` with {"committed": true, "commit", "tx_id"} in its details (it said retryable, and a client that retried applied the write twice; exit code, kind and text unchanged), and the SDK returns the write's result with the error (it returned an empty result); in amend mode a document only origin changed is no longer a conflict, and "ours" no longer overwrites it; a collection named DOC_* is no longer taken for one stream; an "ours" resolution keeps the schema version; a torn main is refused by the fast-forward and the integration instead of being replaced by origin's tip; a fetch that loses the tracking-ref race runs another pass; the backoff is capped at 6.4 s (it overflowed past about 38 passes); the SDK's Push, rejected, matches ErrSyncConflict (same text: "remote ahead; sync required"); a fetch waiting behind another ends with its context; a push that found origin already at the commit moves the tracking ref; fetch and sync refuse a collection git takes for its own directory ("origin's main holds the collection %q, which git takes for its own directory: invalid collection name"), so a clone without it cannot sync from an origin that has one until origin is repaired (no repository written since v0.3.1 can have one). No characterization assertion changed; one error text is gone with the read it reported ("read remote commit").
- R2-7, a durability change to put to the user: a replay flushed every loose object and the ref to the device at every durability level; it now follows the level (C47): under full the guarantee is the same with fewer device flushes, under ordered and relaxed a replay flushes what a document write flushes there. Measured: `sync` replaying 1 commit 283 -> 149 ms, 10 commits 1,317 -> 168 ms, --on-conflict ours 483 -> 146 ms (relaxed; full is the same within 5%); the SyncReplay benchmark of 100 commits a side 10.0 -> 1.75 s. Every other sync, push and auto-sync row is within 3% (30 alternating rounds, release-flag binaries), write benchmarks equal.
- R2-7, not implemented because it costs time (for the user): making the system-git fetch fallback keep a pack (-c fetch.unpackLimit=1) so that fetched objects are flushed: +18.6 ms on a fallback fetch of one commit (63.0 -> 81.6 ms); it applies only when go-git cannot authenticate and git is used, and only to fetches under 100 objects; without it a power loss after such a fetch can leave main naming objects that never reached the disk. It also needs the runner to accept a setting before the command.
- R2-7, narrow readings recorded: C8 lists only what the local side changed since the base, and a local update of a document origin already has still conflicts in amend mode (two tests pin it; the three-way reading is one line and would flip them); core.Repo.Store stays exported (five wire files outside the package use it; no driver reaches it for fetch, sync or push). Lines outside its files: gitrepo/fsutil.go (syncDirFull removed, unused), cli/cmd_doc.go (the four writes hand their result to runDocWrite so the error can carry the tx id), wire/core/remote.go (new).

- R2-10b (2f1da63 on the branch, backup and restore). Defect fixes a caller can see, each with a test that fails on the start commit: a backup reads db.yaml, collections/ and migrations/ once, before the bundle, and archives those copies (db.yaml could name a migration whose schema and migration file the archive lacked); a restore builds in a scratch directory next to its target, verifies there, forgets the repository's handles, and publishes by rename, so something that appears at the target meanwhile is refused with the existing texts and never deleted, a failed restore leaves nothing at the target and creates no parent directory, and the handles are forgotten before any directory goes (Windows); backup stages next to its output and restore next to its target instead of in the system temporary directory, so a missing $TMPDIR no longer fails either.
- R2-10b, characterization assertions that pinned the defect and changed (4): charAssertStagingDir of TestCharBackupArchiveLayout (the staging directory inside os.TempDir() -> inside the output directory; the name pattern is the same); TestCharBackupOutputPathFailures "temporary directory is missing" (the backup failed with "create staging dir" -> it succeeds; the old assertions moved unchanged to a new subtest where no directory can take the staging directory); TestRestoreVerifiesThroughIntegrityVerifierFunc (the verifier got the target -> the directory the restore built in); the directory listing after a failed restore (["keep","restored"] -> ["keep"]). TestTargetStatesAndUndo became TestTargetStatesAndScratchCleanup, moved to what replaced the undo.
- R2-10b, error texts that moved, all a consequence of building next to the target (C18), found by running 31 failure cases with both binaries; the other 28 are identical: an absent target in a read-only parent says "create staging dir: mkdir <parent>/ledgerdb-restore-N: permission denied" where it said "init restore repo: create repo dir: mkdir <target>: permission denied" (exit 1 both); a target that is an empty read-only directory likewise; an invalid archive AND an unwritable target together exit 1 with "create staging dir" where they exited 2 with "invalid backup archive" (the staging directory is now made before the archive is read; keeping the old order needs a second code path for a double fault, not done); git and OS errors raised while the repository is built name the scratch path; new text for a failed publish: "move restored repository into place: <cause>".
- R2-10b, not implemented because it costs time (for the user): flushing what a restore writes before it reports success: 9 to 10 ms under full and 2 to 3 ms under ordered, whatever the size (about +3% of a restore of 1,000 documents, +0.3% of 10,000), nothing under relaxed; without it a power loss shortly after `restore` returns can leave the target missing or with empty files, as for a clone. Backup needed nothing: its archive was already flushed before and after its rename.
- R2-10b, speed (release-flag binaries, 30 alternating rounds, 1,000 and 10,000 documents, full and relaxed): backup, backup verify, restore and restore --skip-verify within noise on minima (no minimum more than 1.1% above the base; five p50 cells 3% to 5.4% above on a machine another package was stressing; CPU time within 1% in a second run); the one added step is the publishing rename, 0.2 ms. Binary +34 KB.

- R2-10b, my measurement after its gate (release-flag binaries ddc8aca vs 2f1da63, 1,000-document repository, durability full, 12 alternating rounds): backup -0.3% instructions (288.6 -> 289.2 ms median), backup verify -0.1% (299.4 -> 301.6 ms), restore +1.0% (299.8 -> 297.3 ms), restore --skip-verify +2.3% (253.2 -> 250.3 ms; minimum 237 -> 242 ms). The restore's extra instructions are the scratch directory next to the target and the publishing rename, which are the fix; the medians do not move.

- R2-6b (589bf7f = the agent's aab882d cherry-picked onto 2f1da63, gate green; the git adapter's compaction, locks, read and write costs, truncate). Integration: R2-7 (sync) and R2-6b (truncate) had each added a Store.MainHead with the same signature; one is kept, the sync one, which reads the ref files without opening the repository. It answers "" and no error where there is no repository, and the listing of the streams that follows reports the path with the text it always had, so a truncate outside a repository fails as before R2-6b. The agent's new assertion that MainHead itself fails there became three: MainHead answers "", Truncate fails with "open git repo: repository does not exist", and nothing is left in the directory (TestTruncateRefusesAPlanComputedOnAnotherCommit).
  Behaviour a caller can now see differently, each with a test that fails on the start commit unless noted: four clients writing while one closes no longer panic ("sync: WaitGroup is reused before previous Wait has returned": TestCloseWhileOtherClientsWrite); Client.Close waits for the compaction of its own repository, not for every client's; a second concurrent Close returns after the first closed the sidecar (the gap R2-8 left); Runtime.Close cancels the merges in flight instead of waiting for them (a cancelled merge leaves every pack in place; serve still waits first), and inline compaction stops when the command's context ends; a background round flushes its merged pack when any write it answers synced (it kept the answer of the write that started the goroutine); a compaction that fails is reported once through RuntimeOptions.CompactionFailed, which both roots log as a warning of the default logger (CLI: one line on stderr; SDK: the host's default slog handler), and the packs of a merge that failed for what it read are named in ledgerdb-compact.lock (the file was always empty) and skipped while they are all there unchanged; a write releases the handle of its repository between attempts and waits for the lock of main to go instead of sleeping a random time (same five attempts, same 375 ms in all); ReadLedgerRef and UpdateLedgerRef do not wait for the handle; a truncate plan is refused when main moved since it was computed ("reference has changed concurrently: refs/heads/main is at X, expected Y", matching domain.ErrRefChanged), leaves no ledgerdb.lock in a directory that is not a repository, and flushes its plan commit before its branch (the user's decision 3; new error "sync plan commit: <cause>"); AheadBehind stops at the commit where two linear histories join instead of walking both whole; the git runner returns at most 2 s after git is gone (cmd.WaitDelay).
  Defect cases whose result changed: ScanStreams with a base that exists and cannot be read fails with "resolve base commit <since>: <cause>" and no sentinel, where it said ErrBaseCommitNotFound: `integrity verify --since` then exits 1 instead of 2 and `--incremental` fails instead of silently verifying everything (a revision that names nothing still gives ErrBaseCommitNotFound); AheadBehind on a history with an unreadable commit below the join returns counts instead of "walk exclude: object not found"; a blob shorter than it declares is an error (io.ErrUnexpectedEOF behind each caller's text) instead of short data; an index rewritten in place under its name without a change of the directory is noticed by a handle at the next lookup that misses, not at its next acquire (a miss always lists, and objects are content-addressed, so a stale pack list can only cause a miss, never a wrong answer).
  Characterization assertions changed: TestCharacterizationTruncateOutsideRepository lists no ledgerdb.lock where it pinned one (the error assertions are untouched); TestTruncateFlushesItsTwoBranchesOnly is renamed TestTruncateFlushesTheDeviceTwice and now expects the three writeouts of the plan commit between the two branch flushes and git asked for core.fsync=loose-object (decision 3). No test deleted; 1,319 -> 1,346 test functions; one new test skips on Windows (a compaction deletes under the handle there).
  Not done, and why: the truncate message keeps its bytes (pinned) and the documentation was corrected to say what it holds; TruncatePlan gets no BaseCommit field (its shape is pinned), so the base travels as an argument; flushing EVERY merge (C3) is not implemented because it costs the relaxed write that triggers one: measured by the agent on a variant, +5.6 ms on the relaxed put that merges (one put in 25), +7.5% on a relaxed bulk import of 5,000 documents, Client.Close p90 0.17 -> 3.6-12.4 ms. It is the user's decision, with the agent's cheaper design (a pack published without a flush stays owner-writable, a flushed one read-only as today; a merge flushes only when a source is read-only: relaxed-only repositories never pay).
  The handle cache now skips the listing of objects/pack when the directory's modification time proves nothing was added or removed (one stat; the listing must have run more than 2 s after that time, the pack reader's margin). I checked the argument: a change after the listing gives the directory a newer time; a change between the reading of the time and the listing shows at the next check; a file rewritten in place does not show, which is the case above.
  My measurements (release-flag binaries 2f1da63 vs 589bf7f). CLI session, 21 commands, 12 rounds, full and relaxed: every command within +-0.8% instructions and the differences change sign between the two levels, except index sync. Focused runs, 25 rounds, 8 documents: doc get +0.03%, doc log 0.00%, doc put -0.45%, status +0.23% (min -0.11%), integrity verify +0.03%, backup +0.16%/+0.06% (a +4.2% of the session run did not repeat), index sync with nothing new +0.12%; index sync (first) +0.50% and (incremental) +0.52% instructions, +0.3 to +0.4 M per process, wall time equal (12.85 -> 12.91 ms and 11.75 -> 11.69 ms). On the 1,000-document repository: first sync +0.2 to +0.5% instructions, wall time equal or lower in four runs of 12-14 rounds (37.60 -> 37.60, 37.70 -> 37.75, 37.89 -> 37.67, 37.68 -> 37.25 ms); stats -3.3% instructions; integrity verify -0.3%.
  What the index sync difference is: the two binaries do the same work (same acquires, pack listings, object reads, no fallback to go-git, same allocations: counted with an instrumented build), but the new one maps about 45 to 55 more 16 KiB pages of the executable (page reclaims 1,585 -> 1,628; max RSS +0.7 MiB, all of it in the binary's __TEXT, none in the heap), and a page-in costs about 6,000 kernel instructions. It persists over six random function layouts of each commit (1,816-1,827 against 1,871-1,883 reclaims), so it is not layout. It disappears when the main goroutine's stack is grown before the command runs (1,589 against 1,593 reclaims): the pages are the function tables the runtime reads when it copies a growing stack. The new state walker is a loop where the old one recursed, so the stack now grows later, deep inside SQLite, with more frames to adjust. On Linux the new binary touches fewer pages in the same run. No frame of the package is large (the largest on the path is readStateBatch, 552 bytes). I left it: it is not work the command does, it has no wall-time effect I can measure, and moving a stack growth is not a design.

- R2-9 (18f81cc, the CLI; agent commit 5477ea5, cherry-picked unchanged; gate GREEN, gate-18f81cc.log). Defect fixes a caller can see, each with a test: serve and the REPL hand every global flag their own invocation set to each request and line that does not set it (--sign-key, --sync=false, --durability, --json and the log flags used to be dropped: `--durability typo serve` then a put exited 0, `--json serve` answered a request without --json in text); a REPL line is an invocation of its own, so its error is rendered with its own --json and a doctor that ends warn or critical prints its report alone (it also printed "Error (internal): doctor: warn"); a dry run of `migrate apply` and of `maintenance snapshot` no longer fetches or syncs; `doc put` and `doc patch` read `--file -` from the standard input of the command, which is the "stdin" of a serve request (it failed with "open -: no such file or directory", exit 1, while serve's own advice told the client to send the content in "stdin"); the default logger is installed once, by the invocation of the process (a request of serve or a line of the REPL builds its logger and installs none; library log records of a request go to serve's stderr, no longer into that response); serve no longer swaps os.Stdout and os.Stdin; a request line of serve is limited to 2 GiB - 1 (a longer one is dropped and answered with a validation error; it grew without bound); serve's reader ends at shutdown where the read takes a deadline; a failed write-through backs off for requests that changed nothing (1 s, doubling, capped at 1 min; a write or a moved main retries at once; it re-ran the failing sync for every request); `index watch --audit-log -` shares one locked stdout with the results, prints the error of closing the audit log, and reports a metrics-server failure from its loop; `schema scaffold` creates its file with O_EXCL (it wrote through a dangling symlink); the status column of `maintenance run` is padded before it is styled.
  Classification: indexapp.ErrStateChanged is a retryable conflict, exit 4 (it exited 1; the sentinel is new in this round and in no release); five sentinels moved from their commands into the table with their codes; a named-faults class (exit 1) and a compatibility class for the pinned codes; four errors have no sentinel the CLI may name and keep exit 1 (the restore's "move restored repository into place", an --indexes that does not parse, "repository already exists", the non-loopback metrics address). The text table of cobra's usage errors is gone: marks are set where errors arise and cobra is asked for what it raises itself.
  Structure: internal/cli no longer imports internal/platform (the log handler comes through Deps.Logging, implemented in the new internal/wire/logging.go), archtest refuses it and refuses any root but internal/wire and pkg/ledgerdb importing the CLI; serve calls the index sync use case and maintenance.DuePolicy; the command tree is a nested table; a line writer keeps the first error of a text report.
  Characterization assertions changed: none; no golden changed. No test deleted; 1,394 -> 1,420 test functions; I compared every test body by name (r2/testbodies.py, testshape.py): 23 hunks are more than a rename, all signature adaptations (`Logging: plainLogging{}` in fake Deps, `--durability relaxed` on init/collection apply, the new Prepare signature, DuePolicy fields in TestServeMaintenanceScheduling with the same assertions).
  Not done, and why (both cost every process at start-up; the owner decides the first): the signal handler in Execute with Ctrl-C in the REPL (C27): signal.NotifyContext starts the runtime's signal thread and a goroutine; measured by the agent on the start commit plus only that call, 25 rounds: version +1.65% instructions (56.55 -> 57.49 M), doc get +1.62%, doc put +2.20% relaxed / +1.99% full, init +1.44%, +0.1 to +0.35 ms and +0.3 MiB each. It would buy: on Ctrl-C or SIGTERM the cancellation paths run (backup and restore clean up, maintenance records the interrupted run, git children are killed, the ref lock is removed instead of going stale for 30 s). Installing it only in the long administrative commands costs those the same amount and the hot paths nothing. The generic spinStep[T] (B24): nine instantiations add 36.5 KB to the binary and cost `version` +0.36% instructions and 8 page reclaims; it would save three lines at nine call sites; not implemented, the closures stay.
  Help texts left as pinned, inexact, for the owner to decide (the agent's wording is in its report): clone (which token goes to which host), truncate ("records the plan"), repl and serve (global flags now apply to lines and requests; serve also says nothing of the line limit, the backoff or `--file -`), `doc put/patch --file` ('-' reads standard input).
  My checks. Black-box differential of the two release binaries (abrel/bb.py: 523 invocations: help of all 45 command paths, bare, stray, bad flag, missing repository, in text and JSON; every command on a repository with success and error cases; restore, clone, sync, push; a REPL script and a REPL on stdin; two serve sessions of 26 lines with and without --index-db): 522 identical after hiding hashes, times and sizes; the one difference is the REPL line with its own --json, as intended. Spot checks on both binaries: `--file -`, `--json serve`, `--durability typo serve`. Consumers: the TypeScript SDK starts serve with --repo only and puts the flags in each request; Storifly spawns one process per operation and uses neither serve, repl nor `--file -`.
  My measurements (release-flag binaries d9ad13a = 589bf7f code vs 18f81cc). Session, 21 commands, 12 rounds: relaxed -0.36% to +0.34% instructions, 17 of 21 rows negative; full -0.62% to +0.62% with signs changing between the two levels. Focus, 25 rounds: index sync -0.15% / -0.09% / -0.17%, doc get +0.10% (min -0.02%), doc log -0.01%, doc put -0.04%, status -0.09%, integrity verify -0.15%, backup +0.17% / +0.05%. 60 alternated runs: doc get 61.61 -> 61.54 M, status 58.95 -> 58.89 M, doc log 61.53 -> 61.55 M; wall time equal (9.88 -> 9.88, 9.66 -> 9.53, 9.95 -> 9.89 ms). Binary +17,568 bytes. Agent: in-process allocations lower on every command (doc get 1,052 -> 1,037, serve get 1,089 -> 1,052).
- R2-11 (e7c8dc6, the git adapter in packages; agent commit d246f47, cherry-picked unchanged on top of R2-9 without a conflict; gate GREEN, gate-e7c8dc6.log). internal/infra/gitrepo stays the document store (Runtime whole, handle cache, compaction registry, Store, Maintainer, Inspector, ManifestRepair, sync mechanics: 10,374 non-test lines, was 14,905) on four packages none of which imports it: gitexec (580 lines: the Program, Run/RunIn/RunRemote, the ceiling), objstore (2,876: batch and flush protocol, pack write and merge, ref update, repository lock, OpenStableRepo), remote (1,117: tokens, push, fetch, clone through git; owns the fetch locks), maint (469: object counts, orphan packs, the maintenance record); the Windows sharing retry moved to internal/platform/sharing*.go. No file outside the adapter changed but those five; the four names the CLI's tests import still come from gitrepo; archtest unchanged. What a compaction does under its locks is objstore.MergeDuePacks (I compared it with the old function line by line: same order, same note handling); when it runs and the deletion stay with the runtime.
  One behaviour a caller can see differently: a sync that reads a blob holding fewer bytes than it declares fails with "read <path>: unexpected EOF" (treeReader.file returned the short bytes with no error; it now reads through blobBytes like every other blob read). Test TestTreeReaderRefusesABlobShorterThanItDeclares, which the agent saw fail on the old code. Error format strings: 278 before and after; two lines differ in count only.
  Not merged, and why: findEntry (scans, finds an entry in an unsorted tree, 5 ns and 0 allocations on a small tree) stays apart from childEntry (asks go-git, which misses in an unsorted tree and allocates 6 to 17 times per lookup); treeReader.headTx keeps its own read (resolveHead would change the text of an unreadable HEAD); the object writers of sync_replay.go keep their three different wrappings; format detection keeps its own rule (a test pins that DOC_tooshort is not a stream); the manifest key switch stays a switch (a table costs 73 ns and one allocation per start-up); backupfile keeps its copy of the rename retry (removing it is outside the lines the package could edit: for the sweep); invalidateRepo keeps its map entry (removing it needs a re-check under the handle's mutex in acquireRepo, a hot path; the leak is one empty handle per restore in a resident serve).
  Answer to an earlier question: a clone copies origin's main as it is and checks no name under documents/ or state/, so a clone can bring in a collection named as git's own directory; no check added.
  No test deleted; 1,394 -> 1,396 test functions alone, 1,422 with R2-9; 43 tests moved with their code. I compared every test body by name: 85 changed, 27 hunks more than a rename, all the new `ops` argument of UpdateRef, the Origin receiver of the system-git calls and gofmt wrapping two closures.
  My checks: build and vet for windows/amd64 and linux/amd64 on the integrated tree; black-box differential 18f81cc vs e7c8dc6: 522 of 523 identical, the one difference a byte count that also varies between two runs of one binary.
  My measurements (18f81cc vs e7c8dc6, release flags). Session, 12 rounds: every command within +-0.5% of instructions except the reads at the default layout: doc get +0.29% relaxed / +0.76% full, doc log +0.73% / +0.46%, with wall time equal or lower. Focus, 25 rounds, against 18f81cc: doc get +0.45% (min +0.19%), doc log +0.11%, status -0.01%, doc put +0.10%, index sync +0.18% / 0.00% / +0.08%. 60 alternated runs: doc get 61.54 -> 61.63 M (+0.16%), page reclaims 1,407.5 -> 1,413, max RSS +74 KiB, wall 9.88 -> 9.80 ms; status +0.19%, 1,367 -> 1,372 reclaims, 9.53 -> 9.51 ms; doc log +0.17%, 1,410.5 -> 1,417, 9.89 -> 9.89 ms. Against the start of the batch (d9ad13a) the whole batch is doc get +0.03%, status +0.09%, doc log +0.20%.
  What the read difference is: package order in the executable. Over eight random layouts of each commit (-randlayout, abrel/rl.py, 15 rounds each) doc get is 63.70 M (63.58 to 63.79) before and 63.75 M (63.63 to 63.90) after, 1,709.6 against 1,710.5 page reclaims and the same max RSS: the two commits cannot be told apart, and the spread between layouts of one commit is larger than the difference between the commits. The agent's explanation: gitrepo's first file was auth.go, whose two transport imports fixed where about 180 packages land; a file with those two blank imports restores the old order. I measured that variant (c11o): doc log back to 61.55 M and 1,410.5 reclaims, status half back, doc get unchanged (61.63 M). I did not add it: two imports whose only purpose is link order, which recover part of 5 to 7 pages (about 0.1 M instructions, no wall time I can measure), and which the next change of imports undoes. Binary +33,968 bytes over 18f81cc (two more 16 KiB segment pages; the agent measured +896 bytes on its own base).

- 2026-12-30, the owner: "Simplifique o texto do PR, suba o que tiver que subir e faça merge de tudo já." PR #172 (b736d32, the ownership check of `maintenance run`) merged as e21cc45. PR #173 (batches B and C: a8d231a, ddc8aca, 2f1da63, 589bf7f, d9ad13a, 18f81cc, e7c8dc6, 51e8176, d8d485b) opened with a shortened text; its CI passed everywhere but Windows.
- Windows defect found by that CI and fixed before the merge (f1c7481, mine; local gate GREEN; CI green on the three systems): on Windows a restore to a target that did not exist DELETED a file that appeared at that target while it ran. The publish is one rename, and os.Rename there moves with MOVEFILE_REPLACE_EXISTING, which replaces an existing file also when what moves is a directory; elsewhere the operating system refuses. Files.Publish promises the file is kept and reported (TargetNotDir), and TestPublishRefusesATargetThatWasTaken and TestRestoreLeavesWhatAppearsAtItsTarget ("a file where nothing was") failed on Windows only. The publish now goes through renameNew: syscall.MoveFile (no replace flag) on Windows, wrapped in the *os.LinkError os.Rename returns so texts are unchanged, with the same retry while another handle holds a file (retryHeld); rename as before elsewhere. Side effects on Windows only: a non-empty directory at the target is refused at the first attempt (ERROR_ALREADY_EXISTS) instead of after nine (access denied, 631 ms of waits), and an empty directory that appeared there fails with that cause in its text. The entries moved INTO a formerly empty target (moveInto) keep rename, whose replacement of a file that appears under a repository name is documented. PR #173 merged as cfc895b (merge commit); main = cfc895b; local branch fast-forwarded to it.
- R2-12a (55c2afb, the suites; agent commit 6c99b0d, cherry-picked unchanged onto cfc895b). 151 files, +5,929/-3,956; the only production change is wire.NewProcess(opts ...Option) with WithClock and WithIDs. New helper packages under internal/testutil: testutil (WaitFor, WaitGroup, Receive, all bounded; Diff; CheckGolden; git isolation), fakes (clocks, id generators, hasher, decoder, codec), memstore, gittest, backupfix; apirender.Check. One CLI runner (`invoke`, on runInvocation, which also hands a test the error the command returned by watching the command's hooks through Prepare: no production change): no test runs a bare tree any more; 12 direct runInvocation calls stay in tests of the executor itself, and charProcess runs Execute. No Fatal from foreign goroutines; bare receives and wg.Wait bounded; fixed sleeps replaced by hooks, a fake clock or synctest where there is an event to wait for. 26 new tests (wire Deps families, serve shutdown x5, flush failure before main moves, compaction order under full durability, integrity's five issue codes and two cancellations, dr rollback, truncate to 100% coverage, backupfile's archive publish, two SDK tests, apirender.Check). No test deleted, skipped, renamed or moved; 1,422 -> 1,448 test functions; no product defect found by a new test.
  My check of the tests: testshape prints 116 hunks; I looked at every hunk that removes or changes an assertion line (7): the golden comparisons moved into testutil.CheckGolden and apirender.Check with the same checks (render error, update flag, CRLF, comparison); the audit default-interval test keeps its "not before 1 s" assertion inside a synctest bubble and gains "not after 10 s"; b.Fatalf from a goroutine became b.Errorf and return. Three fakes changed behaviour and none accepts more than before (the agent's list).
  Not done, and why: the CLI characterization tests keep scrubbing ULIDs (the goldens hold the placeholders); the wait before the second truncate stays (truncate.go names its branch from time.Now itself); the CLI's family fakes stay in package cli (a helper package would close an import cycle); maintenance's walkStore and the SDK's reflection on gitrepo.Store stay.
  The production change, measured (release flags, e7c8dc6 code vs 55c2afb): NewProcess is no longer inlined into Execute (cost 97 against a budget of 80): one call more per process, +224 bytes of text, same size on disk (21,784,050), allocations equal (4 allocs, 624 B). 60 alternated runs: version 56.684 -> 56.712 M instructions (+0.05%, min +0.02%), doc get 61.955 -> 61.922 M (-0.05%), status 59.284 -> 59.239 M (-0.08%); page reclaims and RSS equal. Black-box differential: 522 of 523 identical, the difference the byte-count noise. Accepted as it is: the agent's alternative (a second constructor for tests) saves one call that no instrument here can see.
- R2-12b (db4df2d, the benchmarks and the gate; agent commit 14dda07, cherry-picked unchanged). No non-test Go file of the main module changed (binaries byte-identical with -buildvcs=false). bench/: fixtures repacked by git into a set of packs that depends on the commits alone and asserted at first use (base and head had 22 and 5 packs once); cold commands (init, collection apply, clone, migrate apply at full and relaxed; the gate takes the relaxed halves, whose spread does not hide a flush); BenchmarkRevert on 800 transactions with a snapshot; CLIIntegrityVerify and CLIStats on 1,000 documents; CLIDocPut 30x with the put that merged reported apart; the snapshot benchmark builds from internal/wire/core. New files: gitrepo.BenchmarkPutTxCompaction (the write that leaves 24 packs and merges them) and objstore.BenchmarkMergePacks, both at relaxed and full, pinning none of the open decisions. gate.conf also gains BenchmarkVerify and BenchmarkStateTxsSinceFlat; BenchmarkCASContention stays out (its spread on one binary is as wide as the limit). scripts/bench-gate.sh: -benchmem removed (out-of-process benchmarks reported the allocations of their own loop), and a line that runs no benchmark on the head ends the gate with exit 2. tools/benchgate lists a metric one side lacks with its unit. CI lints tools/benchgate. bench/scale kills and waits for fast-import on every error path (tested), repacks at reset.
  The gate as CI runs it, by the agent: against origin/main no significant regression (exit 0, 5:52 against 4:15 before: 1.38 times); against v0.3.2 (the nightly drift) the same, with the new ./bench lines listed as new because the head's bench/ does not compile against that tag. A new line whose benchmark the base lacks is "new (no baseline)" and never fails.
  What the new benchmarks showed, none of it changed (for the review round and the owner): (1) on Linux the peak RSS a benchmark reads for a child includes the parent's across exec (ru_maxrss), so on CI the peak-rss rows of cheap commands and the scale job's RSS budgets read the benchmark process until the child outgrows it; a fix needs a small launcher between the two; (2) MergePacks allocates 6.9 MiB to merge 24 packs of about 32 KiB; (3) a put that merges costs 6.3 ms against 1.2 ms relaxed in-process, 20.4 against 10.4-11.2 ms full, 17.3 against 10.7 ms as a CLI process, and CLIDocPut's peak RSS is 22.6 MiB over 30 puts against 18.2 MiB over 20; (4) an append allocates about 16 times per transaction already in the stream (a revert: 15,370 allocations at 800 transactions, 5,640 at 200); (5) a clone costs the same at full and relaxed because its inferred db.yaml is written with a full flush at any level (so did v0.3.2: not a change of this round; aligning it with the level is a possible speed-up of a relaxed clone for the owner to decide).
- Housekeeping, 2026-12-30: a cleanup at midnight deleted files from the first session's scratchpad (gate.sh, the round-1 reviewer prompt and its tools). The working state now lives in the repository's .claude/refactor-state/ (ignored by git): gate.sh, this log, the batch notes, the briefs, the prompts, the measuring scripts, the linter.

- R2-13 (34bd050, the linter, wrapping, dead code and the comment sweep; agent commit 87d7aae, cherry-picked unchanged onto db4df2d; gate GREEN, logs/gate-34bd050.log). 258 files, +2,587/-2,761. `.golangci.yml` now enables errorlint, revive (exported, package-comments), nolintlint, funlen and gocognit beside the five it had; the limits are the largest values the shipping code has (74 lines: newTree; 51 statements: copyPackEntries; complexity 36: parseManifestFields); test files are excluded from errorlint, funlen and gocognit (a test compares an error with == on purpose, and is as long as its table); 26 `//nolint`, each with its reason. Two interfaces renamed for revive (index.IndexSpecReader -> SpecReader, stats.StatsStore -> Store); the five truncate.Truncate* types keep their names (a reflect test pins them).
  Wrapping (A17, B27, C44): 8 flattened causes became a second %w (the clone, fetch and push fallbacks, the two push rejections, ErrBaseCommitNotFound's cause, the stale-view fetch read, the validator's decode); 15 stay flattened, each with the reason on its line: one would change an exit code (ErrPatchUnsupported's causes are validation errors), three are pinned by tests, nine are packread's corruption errors (a read error whose errno matches os.ErrNotExist would trigger the rescan), two are the SDK's ErrInvalidCursor. The CLI's table holds only two standard-library errors (context.Canceled, DeadlineExceeded: the faults class, exit 1 like the default), so no exit code moves; I checked that list myself.
  Dead code removed (none referenced by a test): backupfile's own copy of the Windows sharing retry (now platform.RenameShared and platform.RetrySharing: same eight delays, same three errnos, same *os.LinkError from renameNew); doctor's statusRank map (a switch: the package has no init any more); IsPackBaseName's hex loop; repoHandle.key; RepoFacts.GitDir; the int result of compactPacksIfDue; the overflow branch of jitteredBackoff (reachable from attempt 39; a write makes 5); a check for io.EOF after scanner.Err; the JSON tags of buildinfo.Info and of domain.Manifest.AppliedMigrations (I checked: nothing encodes either; `version --json` converts to the CLI's own struct). Kept and named as test-pinned: a list of about thirty names. The 386 build is fixed (int64 conversion; same instructions on arm64 and amd64).
  Comments: about 120 cost formulas corrected, cost lines removed where a function has no loop, call or allocation, error catalogues that copied texts reduced from 282 to 20, exit codes copied from the table removed from 26 command comments, no reference to the plan or the reviews left.
  My checks. Token-level comparison of every changed production file (scratchpad tok/difftok.py, go/scanner without comments): 188 of 215 files differ in comments only; I read every hunk of the other 27. Tests: testshape prints 3 hunks, all comments inside test bodies; 1,460 test functions before and after. go mod tidy -diff: clean. Black-box differential db4df2d vs 34bd050: 522 of 523 identical, the difference the byte-count noise. The agent's `cmp` proof could not hold as asked (a comment that changes its line count moves the line tables and the build ID); it showed instead that the machine code of the comment-only checkpoint is identical byte for byte.
  My measurements (release flags, db4df2d vs 34bd050; the machine was at load 10 to 12, so about +-0.5% of noise): binary 21,784,050 -> 21,783,762 bytes. 60 alternated runs: doc get 62.023 -> 61.985 M instructions (-0.06%), status 59.205 -> 59.152 M (-0.09%), doc log 62.358 -> 62.370 M (+0.02%); page reclaims and max RSS equal. Session and focus rows change sign between runs and levels (doc put +0.57% in the full session, -0.20% in the full focus run, +0.05% in the relaxed session). No cost I can find; the agent's quieter focus run had no median above +0.19%.
  Reported by the agent for the review round: about forty defects and behaviour questions with file and line. The ones the defect policy covers go to R2-14 (11b9b4e is its start: PLAN note); the rest are in the agent's report (transcript) and listed in r2-batches.md.

- R2-14 (bd963c6, the defects the round found outside its packages; agent commit d7a8eca on 11b9b4e, cherry-picked unchanged onto f0e299e). Eleven items of briefs/R2-14.md; ten fixed, one in part. Behaviour a caller can now see differently, each with a test that fails on the start commit (one could not run there: it needs the new parameter): Store.PutTx returns the committed PutResult beside ErrDurabilityUnknown and runs the compaction check, and UpdateLedgerRef answers true beside it (no caller uses the pair yet: texts and exit codes unchanged); a replay through a store whose durability does not exist fails with the parser's error, exit 2 (MoveMain treated it as full; a fast-forward flushes nothing and still goes through); maint.WriteRecord has a text for a failed directory flush ("sync directory of ledgerdb-maintenance.json: <cause>"; it would have panicked, and is not reachable from the CLI, whose Maintainer drops that error); `sync --on-conflict ours` fails with "keep local version of <key>: <cause>" when the tip's final state cannot be read or decoded (it wrote the resolution anyway; a tip whose state only needs its patches replayed, errStateUnavailable, is still written on, which is the valid `ours` of today); the flag mistakes of `maintenance snapshot` (--threshold, --max) and of `collection apply` (the collection name, a blank --schema, an unreadable schema file) are reported before the automatic fetch; `index watch` prints a failed audit flush from its loop ("audit log error: <cause>", once per distinct text), through a new onError parameter of the CLI's Index.OpenAuditLog; a clone refuses a main with a collection git takes for its own directory, with the fetch's error, and removes what it made; a backup source that is not below the repository is refused ("collect <root>: cannot archive <file>: not below the repository"; not reachable from the CLI); a restore that fails its verify returns its issues without a TargetPath; the panic of serve's write-through is logged as "serve: index write-through panicked".
  The index source (item 4): a commit without a single parent (every commit of amend mode) is listed by walking its tree and looking up only the transactions it returns; object.Tree.Files looked up the blob of every file first. Same transactions, same order, same texts (both return go-git's errors bare; I compared the two bodies). Consequences in a damaged repository: a missing blob the listing does not return no longer fails a history sync or stats; a cancelled context is reported before a missing blob. Gain: CommitTxsAmend -4.5% bytes and -4.8% allocations; `index sync --mode history` on an amend repository of 300 documents -0.21% instructions.
  Not implemented because it costs every valid run (for the owner): `migrate apply --target` checked before the fetch (a second read of db.yaml and the migrations directory: 64 to 67 us and 50 allocations for five migrations; a free way needs migrate's Apply split into plan and run); "schema is not valid JSON" before the fetch (parsing every schema twice: 7 us for 7.8 KB).
  A cost that was implemented, to tell the owner: a clone reads one more tree (state/) for the refusal: +9 us and 23 allocations in process with one collection, about +0.1 to 0.2% of a clone's instructions, inside the noise of the CLI measurement.
  No characterization assertion changed; no golden touched; 17 new tests (1,460 -> 1,477 functions); testshape prints no hunk. I read every code hunk (tok/difftok.py: 19 of 28 changed production files differ in code). Black-box differential 34bd050 vs bd963c6: 522 of 523 identical, the difference the byte-count noise (the cases bb runs do not hit the changed paths). Write and index-sync benchmarks by the agent: no significant regression, allocations within the spread of one binary against itself; the compiler's escape and inlining report for tx_store.go and ledger_refs.go is identical.
  Seen by the agent and left (review round or owner): ErrDurabilityUnknown is still "not moved" in MoveMain, SaveLocal, fastForwardMain and truncate; the committed result stops at app/doc (a write committed but not flushed prints no result and is not synced: using the pair changes output); the document commands validate after the fetch too (autosync.go); go-git's TreeWalker turns an unreadable subtree into io.EOF, so a listing can come back short without an error (it did before as well).

#### Refused (with reasons)

- A4, C23 (SDK parts adding exported names): the SDK's exported API is frozen (golden test).
- C43 (drop a repository's handles when its last SDK client closes): clients made per operation rely on the process cache; dropping it would re-read every pack index per call.
- A19 ([]error table): it brings back the init function that copied 61 sentinels on every run; measured in the peak RSS of one-shot CLI processes.
- Every part of A13, A15, A18, B21, B30, C34, C39 that deletes a test: the user's rule, tests are never deleted (dead code only a test pins stays, documented).
- C44 (exit-code changes for a malformed migration file and a bundle git rejects): exit codes are frozen.
- C49 (stderr warnings, opt-in strictness flags): pinned outputs and the CLI surface are frozen.
- C7 (configured GitHub Enterprise host): no configuration exists for it, and adding one is a new configuration surface.

## Round 2

- Commit: `0d9aead` (0d9aead docs(changelog): the defects fixed at the end of the round)
- Date: 2026-12-30

### Gate

```
== gofmt -l . -> exit 0, 0 file(s) listed
== go vet ./... -> exit 0

== go build ./... -> exit 0

== go test -race ./... -> exit 0
?   	github.com/osvaldoandrade/ledgerdb/cmd/ledgerdb	[no test files]
ok  	github.com/osvaldoandrade/ledgerdb/internal/app/chain	1.999s
ok  	github.com/osvaldoandrade/ledgerdb/internal/app/collection	2.243s
ok  	github.com/osvaldoandrade/ledgerdb/internal/app/doc	2.665s
ok  	github.com/osvaldoandrade/ledgerdb/internal/app/doctor	2.879s
ok  	github.com/osvaldoandrade/ledgerdb/internal/app/dr	4.563s
ok  	github.com/osvaldoandrade/ledgerdb/internal/app/index	3.198s
ok  	github.com/osvaldoandrade/ledgerdb/internal/app/inspect	3.430s
ok  	github.com/osvaldoandrade/ledgerdb/internal/app/integrity	5.102s
ok  	github.com/osvaldoandrade/ledgerdb/internal/app/maintenance	3.411s
ok  	github.com/osvaldoandrade/ledgerdb/internal/app/migrate	2.963s
ok  	github.com/osvaldoandrade/ledgerdb/internal/app/query	2.863s
ok  	github.com/osvaldoandrade/ledgerdb/internal/app/remote	2.848s
ok  	github.com/osvaldoandrade/ledgerdb/internal/app/repo	3.023s
ok  	github.com/osvaldoandrade/ledgerdb/internal/app/stats	3.079s
ok  	github.com/osvaldoandrade/ledgerdb/internal/app/truncate	2.732s
ok  	github.com/osvaldoandrade/ledgerdb/internal/archtest	3.241s
ok  	github.com/osvaldoandrade/ledgerdb/internal/buildinfo	2.218s
ok  	github.com/osvaldoandrade/ledgerdb/internal/cli	31.430s
ok  	github.com/osvaldoandrade/ledgerdb/internal/domain	1.980s
?   	github.com/osvaldoandrade/ledgerdb/internal/infra	[no test files]
ok  	github.com/osvaldoandrade/ledgerdb/internal/infra/backupfile	2.549s
ok  	github.com/osvaldoandrade/ledgerdb/internal/infra/canonicaljson	5.487s
ok  	github.com/osvaldoandrade/ledgerdb/internal/infra/filesystem	2.666s
ok  	github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo	84.813s
ok  	github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo/gitexec	11.268s
ok  	github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo/maint	3.445s
ok  	github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo/objstore	3.802s
ok  	github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo/remote	12.986s
ok  	github.com/osvaldoandrade/ledgerdb/internal/infra/hash	3.223s
ok  	github.com/osvaldoandrade/ledgerdb/internal/infra/ident	2.998s
ok  	github.com/osvaldoandrade/ledgerdb/internal/infra/jsonpatch	3.978s
ok  	github.com/osvaldoandrade/ledgerdb/internal/infra/packread	13.936s
ok  	github.com/osvaldoandrade/ledgerdb/internal/infra/schema	5.880s
ok  	github.com/osvaldoandrade/ledgerdb/internal/infra/sqliteindex	30.162s
ok  	github.com/osvaldoandrade/ledgerdb/internal/infra/telemetry	12.290s
ok  	github.com/osvaldoandrade/ledgerdb/internal/infra/txv3	6.740s
ok  	github.com/osvaldoandrade/ledgerdb/internal/platform	6.423s
?   	github.com/osvaldoandrade/ledgerdb/internal/testutil	[no test files]
ok  	github.com/osvaldoandrade/ledgerdb/internal/testutil/apirender	2.783s
?   	github.com/osvaldoandrade/ledgerdb/internal/testutil/backupfix	[no test files]
?   	github.com/osvaldoandrade/ledgerdb/internal/testutil/fakes	[no test files]
?   	github.com/osvaldoandrade/ledgerdb/internal/testutil/gittest	[no test files]
?   	github.com/osvaldoandrade/ledgerdb/internal/testutil/memstore	[no test files]
ok  	github.com/osvaldoandrade/ledgerdb/internal/thirdparty/jsonschema	2.392s
ok  	github.com/osvaldoandrade/ledgerdb/internal/tools/clidoc	2.697s
ok  	github.com/osvaldoandrade/ledgerdb/internal/wire	2.169s
ok  	github.com/osvaldoandrade/ledgerdb/internal/wire/core	2.843s
ok  	github.com/osvaldoandrade/ledgerdb/pkg/ledgerdb	2.315s
ok  	github.com/osvaldoandrade/ledgerdb/pkg/ledgerdbsdk	14.677s
== golangci-lint run ./... (the repository's linter, with staticcheck) -> exit 0
0 issues.
== commit 0d9aead (refactor/clean-arch)
GATE: GREEN
```

### Scores

| Reviewer | Emphasis | Score | Quality | Structure | Organization | Readability | Compactness | Comments | Tests |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| A | architecture, SOLID, boundaries | 7.9 | 8.6 | 7.6 | 8.1 | 7.6 | 7.0 | 8.3 | 8.2 |
| B | readability, compactness, comments | 8.3 | 8.8 | 8.3 | 8.4 | 7.8 | 7.9 | 8.4 | 8.9 |
| C | correctness, data, concurrency, tests | 7.6 | 7.2 | 8.3 | 8.3 | 7.6 | 7.2 | 8.0 | 8.5 |

### Reviewer A

1. **Score**: 7.9

The gate is green on this snapshot: `gofmt -l` prints nothing, `go build`, `go vet` (darwin, linux and windows targets), `go test ./...` and `go test -race ./...` pass, and `golangci-lint run` reports 0 issues. Every import points inwards, every function has a doc comment, and every function with a loop has a cost line. The deductions are almost all for excess: layers that only forward, code kept alive for tests, duplication, and micro-optimisations that cost clarity.

Basis: all non-test code in scope was read in full, partly by sub-reviewers working under the same rules; tests were sampled. I re-read the lines cited below myself.

2. **Sub-scores** (items that explain each deduction in parentheses)

- quality: 8.6 (9, 10, 11, 15, 18, 27, 30)
- structure: 7.6 (1, 2, 3, 5, 6, 7, 16, 17, 19, 20, 21, 22, 24)
- organization: 8.1 (2, 3, 7, 12, 13, 23)
- readability: 7.6 (2, 4, 8, 14, 15, 25, 28)
- compactness: 7.0 (1, 2, 4, 5, 6, 14, 16, 20, 26, 27)
- comments: 8.3 (8, 14)
- tests: 8.2 (1, 12, 13, 17, 29)

3. **Recommendations**

**1. Production code kept only because a test pins it**
- severity: high
- location:
  - Unused once tests are excluded (`golangci-lint run --enable-only unused,unparam --tests=false`): `internal/cli/root.go:196,216` (`commandEntry`, `attachCommands`); `internal/infra/gitrepo/objstore/durability.go:363` (`Batch.discard`); `internal/infra/gitrepo/runtime.go:208` (`beforePush`); unused results at `internal/infra/gitrepo/packcompact.go:101` and `sync_fetch.go:122`.
  - Self-declared "only tests call it": `internal/domain/hds.go:55-64`; `internal/domain/sync.go:70-75`; `internal/app/chain/follow.go:166-174,218-226`; `internal/app/chain/chain.go:110-117,120-127`; `internal/app/integrity/ports.go:107-112`; `internal/infra/filesystem/migration_files.go:77-111`; `internal/infra/ident/ulid.go:50-58`; `internal/platform/logger.go:55-76`; `internal/infra/packread/reader.go:45-54`; `internal/infra/sqliteindex/open.go:38-45`; `internal/infra/telemetry/audit.go:80-83`; `internal/infra/gitrepo/manifest.go:386-409`; `maintenance.go:344-348`; `repolock.go:10-20`; `objstore/durability.go:69-71`; `internal/cli/errors.go:300-308`; `internal/cli/execute.go:108-112`.
  - Paid for on production paths: `internal/app/chain/stream.go:70-77` with `internal/app/doc/service.go:190-196` and `patch_service.go:173-176` (one SHA-256 per append-mode patch, computed only for a test); `internal/infra/gitrepo/repocache.go:307-310` (two atomic counters bumped on every object read at `:384,:423`, read only by tests).
  - Test switches inside the production runtime: `internal/infra/gitrepo/runtime.go:180-223` (`testHooks`; `uncached` branches `acquireRepo` at `repocache.go:100`); `repocache.go:249` (no production caller).
  - Guards for ports no root leaves nil: `internal/app/doctor/service.go:376`; `internal/app/maintenance/run_service.go:245,508-510`; `internal/app/dr/backup.go:96-98`; `internal/app/index/service.go:128`.
- problem: The standard forbids dead code. About 40 symbols, fields and branches exist so a test compiles or compares a whole struct, and each says so in its comment. The configured linter cannot see them because it lints tests too.
- fix: Move what a same-package test needs to `export_test.go`; move what another package's test needs to `internal/testutil`; delete the rest with the assertion that only pins it. Replace `testHooks` with boundaries that already exist: one runtime per simulated process instead of `uncached`, `objstore.Ops` and `gitexec.Program` as constructor options. Add a CI lint pass with `--tests=false` for `unused` and `unparam`.
- earns back: compactness 0.8, structure 0.3, tests 0.3

**2. Layers that only forward between a command and the code that does the work**
- severity: high
- location:
  - `internal/cli/deps.go:91-268`: 10 family interfaces with 35 factory methods, plus 27 per-command interfaces.
  - 18 of the 27 are named in no test and have one implementation: `cmd_backup.go:16`, `cmd_collection.go:30`, `cmd_diff.go:15`, `cmd_doc.go:118,170,208,257`, `cmd_inspect.go:21`, `cmd_integrity.go:22`, `cmd_maintenance.go:21`, `cmd_maintenance_run.go:17`, `cmd_query_explain.go:21`, `cmd_repair.go:31`, `cmd_repo.go:16,86,139`, `cmd_restore.go:16`, `cmd_stats.go:21`.
  - One-line forwarders in the root: `internal/wire/documents.go:19-49`, `maintenance.go:15-24,74-87`, `remote.go:12`, `logging.go:22`.
  - Use cases that only forward: `internal/app/query/explain.go:79-84`; `internal/app/maintenance/gc_service.go:45-50`; `internal/app/repo/status_service.go:35-45`; `internal/app/remote/service.go:71-73`.
  - Ports that forward a standard-library call: `internal/app/dr/ports.go:141` to `internal/infra/backupfile/files.go:52-54` (`filepath.Abs`); `cli.Logging` (`deps.go:91-104`) to `wire/logging.go:22` to `internal/platform/logger.go`.
  - Smaller ones: `internal/infra/gitrepo/forget_repo.go:18`, `tree_edit.go:83`.
- problem: `query explain` crosses six hops to reach one adapter call guarded by a blank check. The CLI already imports each use-case package for its option and result types, so the per-command interfaces decouple nothing. The standard says "never a layer that only forwards a call".
- fix:
  - Have family methods return the concrete use case; keep a consumer interface only where a test fakes it or where the root hands over the adapter itself. `deps.go:98-102` cites a binary-size reason for returning interfaces, so check this against the bench gate.
  - Delete `app/query`, `GCService` and `StatusService`: check the blank in the command, and let the root pass the adapter as the command's one-method interface.
  - Resolve backup and restore paths in the driver, as `--repo` is, and drop `Workspace.Abs`.
  - Parse `--log-level` and `--log-format` in `internal/cli` (slog is standard library) and delete `cli.Logging`.
- earns back: structure 0.55, compactness 0.6, readability 0.3, organization 0.1

**3. `gitrepo.Store` and `gitrepo.Runtime` are catch-alls**
- severity: medium
- location: `internal/infra/gitrepo/store.go:36-44` (48 methods, 39 exported, implementing ports of 11 use-case packages); `runtime.go:62-139` (43 methods; several take the store's own path back: `index_source.go:182,286`, `sync_fetch.go:122`, `ledger_refs.go:147`, `format_detect.go:113`); `doctor.go:55-57` (the inspector builds a whole `Store` with empty options to borrow it).
- problem: One type serves documents, collections, index source, stats, sync, gc, truncate and bundles. Any port change touches a package whose tests take 97 s. The package already shows the alternative (`Maintainer`, `Inspector`, `ManifestRepair`; `manifest.go:283-285` explains "Why not a Store").
- fix: One small bound value per port family over a shared `bound{rt, repoPath}`: document store, collection and manifest files (no git handle needed), index source, stats and history, sync, gc and truncate. Move the path-taking `Runtime` helpers onto it; `Runtime` keeps process state and the operations whose repository is an argument.
- earns back: structure 0.4, organization 0.5

**4. The same mechanics written several times**
- severity: medium
- location:
  - "Resolve HEAD, read the tx it names": `internal/infra/gitrepo/tx_store.go:529-546`, `tx_read.go:70-87,255-281`, `stream_list.go:419-440,450-467`, `sync_tree.go:230-248`; the text `"stream tx missing at %s"` appears at `tx_store.go:541`, `tx_read.go:278`, `stream_list.go:434`, `sync_tree.go:245`.
  - Lockstep first-parent walk twice: `sync_history.go:144-167` and `stats.go:237-284`.
  - Commit identity and message as literals: `tx_store.go:738-739,770`, `sync_replay.go:265`; `"ledgerdb tx "` at `tx_store.go:383,746,820`, `sync_replay.go:269,323`.
  - Exclusive lock, then handle: `gc.go:83-95`, `truncate.go:88-98`.
  - Capped doubling backoff five times: `internal/app/index/watch.go:157-165`, `internal/app/remote/service.go:273`, `internal/app/maintenance/due_policy.go:112`, `internal/cli/cmd_serve.go:770`, `internal/infra/gitrepo/tx_store.go:646`.
- problem: Boilerplate the standard forbids. The walk copies differ in more than wording: only the sync copy stops at a merge commit (`sync_history.go:158`).
- fix: One `headTarget(tree, dir)` whose callers map the result; one walk returning the base and both distances; a `ledgerSignature(now)` function and a `txMessagePrefix` constant; one backoff helper.
- earns back: compactness 0.5, readability 0.2

**5. Eight one-method interfaces, a union and eight fields for one adapter**
- severity: medium
- location: `internal/app/maintenance/run_service.go:157-191`; interfaces at `:195,276,282,353,377,423,453,569`; union at `ports_run.go:26-35`.
- problem: `NewRunService` assigns the same value to eight fields. No step has its own implementation or fake; the tests fake the union. There is no variation and no test boundary below `RepoMaintainer`.
- fix: One `RepoMaintainer` interface listing its methods in `ports_run.go`, and one field.
- earns back: structure 0.15, compactness 0.15

**6. The hasher port has no real variation, and the codecs travel as a bag**
- severity: medium
- location: `internal/app/chain/chain.go:61-63`; `internal/infra/hash/sha256.go:31-33` (the whole package is `return domain.TxHash(data)`); the adapter hashing directly at `internal/infra/gitrepo/tx_store.go:545`, `stream_list.go:427,438`, `stats.go:466`; `internal/app/chain/codecs.go:62-70`; `internal/wire/core/repo.go:119-121`; `internal/infra/txv3/codec.go:44-60`; `internal/infra/gitrepo/stats.go:19`.
- problem: The domain fixes the algorithm. A different `Hasher` injected into a use case would disagree with the head hash the store computes, so the port can only be faked, never varied. `Codecs` hands seven members to constructors that use two, hides each use case's real dependencies, and lets the index sync overwrite the clock inside it. `stats.go` is the only file where the adapter decodes TxV3 itself.
- fix: Call `domain.TxHash` from the use cases and delete the port, the package and the fakes. Give each constructor the ports it uses. Have `CollectCommitTxs` return undecoded files and let the stats use case decode. Put the bodies in `txv3.Encoder.Encode` and `Decoder.Decode`.
- earns back: structure 0.25, compactness 0.1

**7. The SDK "composition root" holds behaviour and a process-global runtime**
- severity: medium
- location: `pkg/ledgerdbsdk/client.go:70-74` (never-closed `sync.OnceValue` runtime); `client.go:169` (`context.Background()` for I/O); `index.go:220-340` (SQL rewriting, limits, cursor codec); `index.go:358-382` (reads the adapter directly); `maintenance.go:286-290` (`os.Stat` to choose an option).
- problem: A root should only wire. This one is also the driving adapter, with 1,109 code lines, query logic no use case owns, and the module's one piece of mutable global state, whose file handles live until the process exits.
- fix: Move pagination to a use case over a query port that `sqliteindex` implements; that port would also absorb `GetIndexed`. Let the doctor's sidecar probe decide whether the file exists. Keep the singleton only as the frozen API requires, and close idle pack files when the last open client closes.
- earns back: structure 0.3, organization 0.1

**8. Clarity traded for nanoseconds, with the measurements narrated in comments**
- severity: medium
- location:
  - `internal/app/integrity/verify_service.go:456-525`: fixed-offset path parsing and a hand-written word-at-a-time hex comparator that re-implement `domain.HDSHash` and `StreamPath`.
  - `internal/app/doc/service.go:279-283`: the first-byte test of `domain.IsGitDirName` repeated inline, in a put that commits to git.
  - `internal/app/doc/get_service.go:66-72`: the state read is duplicated in get and patch for "6 to 9 ns more in 880".
  - `internal/app/index/service.go:567-608`: a hand-rolled one-entry map.
  - `internal/cli/cmd_serve.go:65-87` (role marks threaded through `RootOptions`, `invocation` and `newTree` to avoid a dozen one-entry maps); `internal/cli/errors.go:122-131` (`[]*error`); `internal/cli/deps.go:98-102`; `internal/cli/cmd_steps.go:56-59`; `internal/wire/process.go:45-52,61-67`; `internal/wire/core/process.go:94-101`.
- problem: "Compact is not cryptic." These shapes are justified by instruction counts, 36 KiB of binary or 224 bytes of code, on paths that hash, decode or fsync. The numbers are tied to one toolchain and will go stale silently.
- fix: Use the plain form unless a gate benchmark regresses, and then name that benchmark in the comment. Put an allocation-free `domain.IsDocHash` next to `HDSHash` and delete `hexDigits` and `holds`. Replace the marks plumbing with a static sorted table of command paths in `cmd_serve.go`, checked against the tree by a test.
- earns back: readability 0.6, comments 0.4

**9. `diff --limit` returns an arbitrary subset that changes from run to run (bug)**
- severity: medium
- location: `internal/app/stats/diff_service.go:243-268,288-293`; admitted at `:67-70`.
- problem: The cap is applied while a map is walked, before the lists are sorted.
- fix: Collect, sort by document id, then truncate to the limit; the sort is already paid for.
- earns back: quality 0.3

**10. Directory-flush errors are dropped before a ref is moved onto the files**
- severity: medium
- location: `internal/infra/gitrepo/remote/fetch.go:248`; `internal/infra/gitrepo/sync_durability.go:65-70`.
- problem: Both comments promise that a crash cannot leave main pointing at data that never reached the disk, then call the directory flush "best effort". `platform.SyncDir` already tolerates EINVAL and Windows, so an error that comes back is a real one.
- fix: Return the error (`sync pack directory: %w`), with one loose-object flush policy for sync and truncate.
- earns back: quality 0.25

**11. Cancellation is plumbed everywhere but rarely reaches the I/O**
- severity: medium
- location:
  - `internal/cli/execute.go:62-73`: the root context of every one-shot command is `context.Background()`; signals are handled only at `cmd_index.go:336` and `cmd_serve.go:423`.
  - Cleanup that Ctrl-C skips: the scratch directories at `internal/app/dr/backup.go:111`, `restore.go:119`, and the promise in the restore help, "on any failure the target is cleaned up again" (`internal/cli/cmd_restore.go:54`).
  - Context accepted and ignored: `internal/infra/backupfile/backup.go:67`, `restore.go:411`, `files.go:85`; `internal/infra/filesystem/migration_files.go:47,73`; `internal/infra/gitrepo/maintenance_record.go:16,34`, `sync_replay.go:188`; `internal/wire/maintenance.go:52`.
  - I/O without a context: `internal/infra/gitrepo/objstore/refupdate.go:104,166,474`, `packwrite.go:208`, `durability.go:322`; `internal/platform/atomicfile.go:121,217`; an uncancellable sleep at `internal/platform/sharing.go:89-96`.
- problem: Backup, restore, verify, maintenance run, sync and clone cannot be interrupted cleanly; an interrupted backup or restore leaves a staging directory the size of the repository.
- fix: Call `signal.NotifyContext` in the `RunE` of the long commands only, so `ledgerdb version` pays nothing. Honour the context between files in `RepoFiles` and `Install`. State the exemption for bounded syscalls once in the `objstore` and `platform` package comments.
- earns back: quality 0.25

**12. The split of the git adapter moved the code but not its tests**
- severity: medium
- location: own-package statement coverage is `gitrepo/remote` 29.5%, `gitrepo/maint` 56.6%, `gitrepo/gitexec` 69.6%, `gitrepo/objstore` 69.9%. Names exported only for the parent package's tests: `objstore/packwrite.go:208` (`WritePackFiles`), `objstore/packcompact.go:100` (`ListPacks`), and `EncodePack`, `MergePacks`, `PackObject`.
- problem: The four packages cannot be verified alone, and they export internals so that `internal/infra/gitrepo/*_test.go` can reach them.
- fix: Move the pack, orphan, push, fetch and clone tests next to their code with a local bare-repository fixture, then unexport those names.
- earns back: organization 0.5, tests 0.5

**13. Test suites overlap and pin internals**
- severity: medium
- location:
  - Duplicates: `internal/app/doc/service_test.go:64-112` (four tests repeating one constructor literal, subsumed by `write_characterization_test.go:303`); `service_test.go:117` against `write_characterization_test.go:418`.
  - Internals pinned: `internal/infra/sqliteindex/store_test.go:890-1054` (`len(store.readers)`); `internal/app/truncate/types.go:23-89` (a test pins type names, forcing five `//nolint:revive`).
  - Shared mutable fixture: `internal/infra/gitrepo/runtime_test.go:32`, safe only while the tests that set its hooks never call `t.Parallel`.
  - Shims: `sync_usecase_test.go:38,45` add `Sync` and `Push` methods to the production `*Store`; `runtime_test.go:110`.
  - A skip guard whose own comment says it "does not fire at this commit": `sync_concurrency_test.go:140-149`.
  - A policy tested against a second copy of itself: `internal/app/maintenance/due_policy_test.go:28-78`.
  - A fake that ignores the head guard: `internal/testutil/memstore/memstore.go:223-236`.
  - CLI harness sprawl: seven runners at `internal/cli/execute_test.go:151,246,256,273,285,306,319` and two repository initialisers (`deps_test.go:29`, `execute_test.go:330`); the processes they build are never closed (`execute_test.go:67`).
- problem: 60 characterization files hold 31.4k of the 90.8k test lines, beside older suites of the same behaviour. Whole-struct and internal-state assertions are what keep the dead code of item 1 alive.
- fix: One suite per behaviour; assert results and errors, not internal maps or call logs, unless order is the contract. Give mutating tests their own runtime. Turn the shims into helper functions and the skip into `t.Fatal`. Run one walk-order contract test against both memstore and the git store. Collapse the CLI runners to one, with `t.Cleanup` closing its process.
- earns back: tests 0.8, organization 0.2

**14. Comments are complete, but their bulk and boilerplate bury the contract**
- severity: medium
- location:
  - Volume: 23,365 comment lines for 27,953 code lines. `internal/infra/sqliteindex/store.go:392-447` is 56 lines before one function; `pkg/ledgerdbsdk/client.go:47-69` is 23 lines on a 5-line variable.
  - Stock lines: 127 of 837 `Concurrency:` lines are "pure; safe from any goroutine"; "Concurrency: see RootOptions." appears 65 times in `internal/cli`; "Why named fields: … read better by name" recurs at `internal/app/dr/ports.go:104,117` and `internal/app/maintenance/ports_run.go:49`.
  - 79 comment lines in 48 production files cite a test by name; about 42 narrate measurements.
  - Wrong: `internal/infra/gitrepo/packcompact.go:20` says "it returns the number of packs it deleted", but the function returns only `error` (`:40`).
- problem: The reader has to dig for Guarantees and Errors, test names go stale on a rename, and repeated lines carry no information.
- fix: State package-wide facts once in the package comment. Lead each long comment with Guarantees and Errors. Write "pinned by a characterization test" without the name. Move measurements to the benchmark or the changelog. Correct `packcompact.go:20`.
- earns back: comments 1.3, readability 0.65, compactness 0.3

**15. `sqliteindex.Store.ReadDoc` is a retry state machine**
- severity: medium
- location: `internal/infra/sqliteindex/store.go:448-506`; the mutexes at `:46,:51`.
- problem: A bounded retry loop with two `switch` blocks, cases that fall through by comment, and five interacting variables. `Store` mixes the connection, the read-statement cache and the sync vouching under two mutexes.
- fix: Split into `readOnce(ctx, reader, docID)` and `registeredTable(ctx, collection)` so the loop reads as read, then re-resolve and retry. Extract the reader cache and the vouching state as two small types, each with its own invariant.
- earns back: readability 0.3, quality 0.1

**16. The repository path is threaded through every service only to be re-checked**
- severity: medium
- location: 17 calls of `domain.RequireRepoPath`, for example `internal/app/inspect/service.go:20,34,61`, `internal/app/maintenance/gc_service.go:46`, `internal/app/repo/status_service.go:36`.
- problem: The stores are already bound to the path. In services like these the field has no use but the blank check: a constructor argument, a field and a comment each.
- fix: Have the bound store return `domain.ErrRepoPathRequired` from its first call, which is the same place in the order of checks. Keep `repoPath` only where a result reports it.
- earns back: structure 0.1, compactness 0.15

**17. The driver reads the environment and working directory directly, so its tests run serially**
- severity: medium
- location: `internal/cli/root.go:96-104` (`LEDGERDB_*` read in `newTree`); `internal/cli/ui.go:57,64` (`NO_COLOR`, `TERM`); `root.go:400` and `cmd_serve.go:358` (working directory through `filepath.Abs`); `internal/cli/contract_test.go:243` ("Requires: a test that is not parallel").
- problem: An `invocation` carries its arguments and streams, but the environment and working directory are ambient process state. 7 of 157 CLI tests call `t.Parallel`, and the reference generator has to unset the process environment to render defaults.
- fix: Add `Env func(string) string` to `invocation`, defaulting to `os.Getenv` in `Execute`, and pass it to `newTree`, the colour check and the path resolution. Tests then pass a map.
- earns back: structure 0.1, tests 0.15

**18. Error causes are flattened behind helpers the linter cannot see**
- severity: low
- location: `internal/infra/backupfile/files.go:134-136` with `restore.go:216,230,250,330,357,415`; `internal/app/dr/archive.go:119-121` with `restore.go:424,449,498`.
- problem: `invalidf` formats the cause with `%s`, so `errors.Is` loses `gzip.ErrHeader`, `io.ErrUnexpectedEOF` and the rest, and errorlint is not told.
- fix: `fmt.Errorf("%w: "+format, …)` with `%w` for the cause; the texts stay the same. Otherwise state the reason once on the helper, as `packread` does.
- earns back: quality 0.1

**19. The CLI's error table is a hand-kept registry, and use-case types carry presentation**
- severity: low
- location: `internal/cli/errors.go:130-215` (about 80 sentinels); `internal/app/doc/errors.go:33` (`ErrPatchUnsupported` is not in the table, while its twin from the index package is at `errors.go:169`); `internal/app/truncate/types.go:10,14,33` (flag names in sentinel texts, a `Yes` confirmation field); `internal/app/query/explain.go:33-37`; 61 JSON tags in `internal/app` production types while the CLI has its own output structs.
- problem: A sentinel nobody adds to the table exits 1 as "internal" by default, and nothing makes that a decision. No test checks that every exported sentinel is classed.
- fix: A test that walks the exported `Err*` of `internal/app` and `internal/domain` and requires each to be in the table or in an explicit internal-by-design list. Move confirmation and JSON tags to the CLI's structs; the pinned texts stay.
- earns back: structure 0.05

**20. One vocabulary declared several times, and seams of three kinds**
- severity: low
- location:
  - `Clock`: `internal/app/chain/codecs.go:35`, `doctor/ports.go:40`, `dr/ports.go:96`, `repo/ports.go:45`.
  - `internal/cli/cmd_serve.go:279-282,383-392`: a third clock, identical to `platform.MonotonicClock`; `DuePolicy` wired in the driver where `wire.WithClock` cannot reach it; function fields `objectStats` and `maintain` that exist so tests can overwrite them.
  - `internal/app/index/types.go:21-24` is `internal/app/chain/stream.go:21-24`.
  - Two interfaces named `SchemaValidator`: `collection/ports.go:16`, `doc/schema.go:11`.
  - Sleep and random hooks as nil-able fields: `index/watch.go:172-200`, `remote/service.go:272-290`.
  - `internal/archtest/archtest_test.go:97-100` forbids `time.Now` but not `time.NewTimer` or `math/rand`.
- problem: The clock is a port; sleeping and jitter are private hooks. The rule "no clock but through a port" is enforced for only part of the clock.
- fix: One `Clock` and one `TxBlob` in `chain`. One sleeper and jitter port, or allow timers explicitly and drop the hooks. Build `DuePolicy` in the root and fake the `Resident` and `Maintenance` families instead of the function fields.
- earns back: structure 0.05, compactness 0.1

**21. Small traps in the roots**
- severity: low
- location: `internal/wire/maintenance.go:15-24` (hides the embedded `RunService` and `DoctorService` behind methods of another signature); `internal/wire/core/process.go:94-101` (`InitProcess`, exported to save one allocation); `internal/wire/core/process.go:143-145` with `internal/cli/root.go:362-365` (the compaction hook logs through the process-default slog that the CLI installs).
- problem: Shadowing by embedding is easy to misread, and the default logger is a hidden channel between two layers.
- fix: Hold `core.Process` as a named field. Pass the invocation's logger to the hook explicitly; keep `SetDefault` for compatibility.
- earns back: structure 0.05

**22. Rules that sit in the wrong ring**
- severity: low
- location:
  - `internal/app/repo/ports.go:30-41` with `internal/infra/gitrepo/clone.go:71-112`: the adapter infers the format, writes `db.yaml` and decides what to keep, while `RepairManifestService` owns the same policy as a use case.
  - `internal/cli/cmd_serve.go:751-771`: when to re-sync the sidecar and how to back off lives in the driver, unlike the auto-maintenance policy.
  - `internal/cli/cmd_maintenance.go:111-116` repeats the option checks of `internal/app/maintenance/snapshot_service.go:79-82`.
  - `internal/cli/cmd_schema_scaffold.go:20-27,107-125`: a use case inside the driver, with its own sentinels, name rule, template and file write; `--force` truncates in place, so a crash leaves a cut file.
  - `internal/domain/names.go:79-116`, `internal/domain/refs.go:17-22`, `internal/app/stats/service.go:101`: git's NTFS and HFS path rules and a lock-age constant in the domain; a use case passing ref names.
- fix: `CloneService` calls a plain clone port, then the manifest planning it already has. Extract a write-through policy next to `DuePolicy`. Add `SnapshotOptions.Validate()` and call it. Move the scaffold template and name check to `app/collection` and write through the atomic writer. Let the store refuse a git-directory collection name with the domain sentinel.
- earns back: structure 0.05

**23. Package and file layout is uneven**
- severity: low
- location: `internal/app/doctor` (no `doc.go` or `types.go`; one 741-line `service.go`); `internal/app/migrate` (one 435-line file); maintenance ports spread over `ports.go`, `ports_run.go` and `run_service.go:195-569`; `internal/cli/cmd_serve.go` (886 lines covering role marks, protocol types, the loop and reader, write-through and idle maintenance); tests named after work history (`internal/infra/gitrepo/sync_fixes_test.go`, `durability_gaps_test.go`, `tx_store_hardening_test.go`); two tool roots (`internal/tools/clidoc`, `tools/benchgate`).
- fix: Apply the `doc.go` / `ports.go` / `types.go` / `errors.go` split everywhere; split serve into protocol, loop and sidecar files; name test files after the file they test.
- earns back: organization 0.5

**24. Package-level mutable state and aliasing kept for tests**
- severity: low
- location: `internal/infra/gitrepo/objstore/durability.go:103` (exported, assignable; "Never assigned" is only a comment); `objstore/packwrite.go:125` (process-wide pool); `internal/infra/gitrepo/runtime.go:246-248` (the origin holds pointers into the runtime so tests can replace fields after construction).
- fix: `func PlatformOps() Ops`; hang the pool on the batch owner; make the git program and the flush table constructor arguments and give the origin plain values.
- earns back: structure 0.05

**25. The lint ceilings sit at today's maxima**
- severity: low
- location: `.golangci.yml:17-33` (74 lines, 51 statements, complexity 36); `internal/cli/root.go:94`; `internal/infra/gitrepo/objstore/packcompact.go:555`; `internal/infra/gitrepo/manifest.go:95`; `internal/platform/atomicfile.go:217,297-314` (`probe` returns four values and writes the file at `:308`); six `//nolint:gosec` for a linter the configuration never enables (`objstore/packwrite.go:6,113`, `durability.go:437`, `packcompact.go:7,504,726`).
- problem: 65 functions exceed 40 code lines. The limits stop growth but do not ask for "short functions".
- fix: A merger struct for `copyPackEntries`; a per-key table for the manifest parser; a small result struct for `probe`, with the write moved to its caller. Then lower the limits and drop the stale directives.
- earns back: readability 0.3

**26. Single-use helpers and repeated command boilerplate**
- severity: low
- location:
  - About 80 unexported functions of six body lines or fewer are referenced once (script count). Examples: `internal/infra/gitrepo/tx_store.go:646`, `repocache.go:396`, `state_walk.go:62`; `internal/cli/cmd_serve.go:788`; `internal/domain/names.go:181`.
  - Nine one-line group constructors, each with its own doc comment: `internal/cli/cmd_doc.go:17`, `cmd_index.go:24`, `cmd_collection.go:14`, `cmd_inspect.go:14`, `cmd_integrity.go:15`, `cmd_maintenance.go:14`, `cmd_migrate.go:13`, `cmd_query_explain.go:15`, `cmd_schema_scaffold.go:31`.
  - Near-identical manifest output structs: `internal/cli/cmd_repo.go:209`, `cmd_stats.go:90`.
- fix: Inline the helpers that name nothing the call site does not already say; keep the ones that carry a rule, such as `isNewer`. Put `(use, short)` for groups in the command table. Share one manifest output struct.
- earns back: compactness 0.15

**27. Telemetry owns a copy of Prometheus' exposition**
- severity: low
- location: `internal/infra/telemetry/scrape.go`, `format.go`, `metrics.go` (1,392 lines); `go.mod` still requires three Prometheus modules for tests only (the binary links none); `metrics.go:576-591` (`stop` does not wait for the `Serve` goroutine).
- problem: Content negotiation and several formats are maintained by hand for seven metrics on an opt-in endpoint. The scrape is pinned byte for byte, so this is a cost to weigh, not a change I am asking for.
- fix: Close a `done` channel in the goroutine and wait for it in `stop`. Decide separately whether the pinned compatibility is worth the code.
- earns back: compactness 0.15, quality 0.1

**28. The `Index` family has tuple-shaped ports, and the watch's error plumbing is written twice**
- severity: low
- location: `internal/cli/deps.go:174,181,191` (a constructor function plus a closer plus an error; four return values; five positional parameters with a callback); `internal/cli/cmd_index.go:232,259` and `:244,279` (the same non-blocking send and the same receive, once for metrics and once for audit).
- fix: Return small structs (`Sidecar{New; io.Closer}`, `MetricsServer{Observer; Addr; Stop}`) and use one first-error channel type with `keep` and `take`.
- earns back: readability 0.05

**29. The scale harness is outside the gate**
- severity: low
- location: `bench/scale/*_test.go` (`//go:build scale`); `.github/workflows/ci.yml:104-107` builds and vets without the tag; only the nightly job in `bench.yml:184-201` compiles it.
- problem: An SDK signature change breaks 1,218 lines of harness unnoticed until the nightly run; the linter skips it too.
- fix: Add `go vet -tags scale ./bench/scale/` to the CI gate.
- earns back: tests 0.05

**30. Other behaviours I believe are defects (several pinned or documented; reported, not asking to change pins)**
- severity: low
- location:
  - `internal/app/truncate/service.go:240-261`: a date after 2262 or before 1678 wraps; 3000-01-01 reads as 1830.
  - `internal/app/maintenance/snapshot_service.go:94-96`: cancellation returns a zero result after snapshots were written.
  - `internal/app/maintenance/run_service.go:514-517`: the sidecar maintainer's error is dropped when it reports a skip.
  - `internal/app/collection/indexes.go:21-43`: a bare JSON object passed to `--indexes` is split at its commas instead of refused.
  - `internal/infra/gitrepo/packcompact.go:45-48`: any repository-lock error, not only busy, is swallowed.
  - `internal/infra/gitrepo/clone.go:110`: the cleanup error is dropped.
  - `internal/infra/gitrepo/tx_store.go:241-245` through `:826`: with signing on, `git commit-tree -S` runs while the repository handle is held, so every reader in the process waits for gpg or ssh.
  - `internal/cli/cmd_index.go:150,349`, `cmd_serve.go:846`: the sidecar's close error is dropped after it was written, so `index sync` can report success on a failed close.
  - `internal/cli/cmd_repl.go:144,159-169`: the exit code of a line is dropped, so `repl --script` exits 0 when a command fails.
  - `internal/cli/cmd_serve.go:498-507`: the reader goroutine is left behind when stdin has no read deadline.
- fix: Validate before I/O. Return partial results beside the error. Report non-busy lock errors to the compaction hook. Join the close error into the result on the success path. Release the handle around signing, or bound it with a timeout.
- earns back: quality 0.3

### Reviewer B

1. **Score**: 8.3

   Basis: `go build`, `go vet`, `gofmt -l` and `golangci-lint` are clean, and `go test ./...` passes. A `-race` run over `internal/app`, `domain`, `platform`, `telemetry`, `sqliteindex`, `packread` and `pkg` also passes; the rest was not run under `-race`. Every type and function has a doc comment, every function with a loop has a `Time | Space` line, and every test name cited in a comment exists. The score is the sub-scores weighted towards this review's emphasis (readability, compactness, comments).

2. **Sub-scores**

   | quality | structure | organization | readability | compactness | comments | tests |
   | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
   | 8.8 | 8.3 | 8.4 | 7.8 | 7.9 | 8.4 | 8.9 |

3. **Recommendations**

   Each item ends with the sub-score points its fix earns back; together they account for every deduction.

   1. **severity: high** — production code that only tests reach
      - **location:**
        - Symbols: `internal/cli/root.go:193-241` (`commandEntry`, `attachCommands`, with a `panic`); `internal/cli/errors.go:300-309` (`ExitCode`); `internal/app/chain/follow.go:167-174,218-226` (`Complete`, `Visited`, and the counter at `:48,108`); `internal/domain/hds.go:55-64` (`HDSPath`); `internal/platform/logger.go:55-84` (`ConfigureLogger`); `internal/infra/ident/ulid.go:49-57`; `internal/infra/filesystem/migration_files.go:76-110`; `internal/infra/packread/reader.go:44-53`; `internal/infra/sqliteindex/open.go:38-45`; `internal/infra/gitrepo/maintenance.go:344-348`.
        - Fields and sentinels: `internal/app/chain/stream.go:70-77` with `internal/app/doc/service.go:190-196,209-210` and `patch_service.go:173-176` (a SHA-256 per append-mode patch computed only for a test); `internal/cli/execute.go:109-112,157-159`; `internal/domain/sync.go:70-75`; `internal/infra/telemetry/audit.go:80-86`; `internal/infra/gitrepo/runtime.go:201-208` (`beforePush`); `internal/app/chain/chain.go:110-127`; `internal/app/integrity/ports.go:107-112`.
        - Nil-port branches: `internal/app/doctor/service.go:376-378,642-647`; `internal/app/index/service.go:128-130`; `internal/app/maintenance/run_service.go:246,509`; `internal/app/dr/backup.go:96-98`; `internal/app/doc/patch_service.go:96-98`.
      - **problem:** The standard says no dead code. Each of these carries a comment saying no production code or composition root reaches it and that it stays because a test pins it. That is about 25 sites of code, fields, sentinels and branches that a reader must rule out.
      - **fix:**
        - Move same-package accessors to `export_test.go`, which the repository already uses (`internal/cli/export_test.go`).
        - Point cross-package tests at the production entry (`OpenWithOptions`) or at `internal/testutil`.
        - Delete the fields, sentinels and nil-port branches, and let the test doubles own them: the fake store derives `StateTxHash`, and a test source that cannot walk delivers nothing.
      - **earns back:** compactness 0.6, quality 0.4, organization 0.3, structure 0.2, tests 0.2.

   2. **severity: medium** — one-shot commands can never be cancelled
      - **location:** `internal/cli/execute.go:62-73` (`context.Background()`, by design); only `internal/cli/cmd_index.go:336` and `cmd_serve.go:420-427` install signal handling. What an interrupt skips: `internal/infra/gitrepo/tx_store.go:186-190,390` and `objstore/refupdate.go:291-299`; `internal/domain/refs.go:22` (30 s).
      - **problem:** Contexts are threaded through every I/O call, but for backup, restore, clone, sync, verify, index sync, maintenance and truncate nothing can end them. SIGINT kills the process, so no deferred `Abort`, `Unlock` or staging cleanup runs. A `main.lock` left behind blocks writers with retryable conflicts until it goes stale. The start-up cost quoted in the comment is real, but only fast commands need to avoid it.
      - **fix:**
        - Add one helper that wraps a `RunE` in `signal.NotifyContext(cmd.Context(), os.Interrupt, syscall.SIGTERM)`.
        - Apply it only to the commands that write or run long; leave `version`, `doc get` and `status` as they are.
        - Add a test that cancels mid-write and asserts no `refs/heads/main.lock` and no staging directory remain.
      - **earns back:** quality 0.5.

   3. **severity: medium** — CLI ports with no second implementation
      - **location:** `internal/cli/cmd_doc.go:118,170,208,257`; `cmd_backup.go:16`; `cmd_collection.go:30`; `cmd_diff.go:15`; `cmd_inspect.go:21`; `cmd_maintenance_run.go:17`; `cmd_maintenance.go:21`; `cmd_query_explain.go:21`; `cmd_repair.go:31`; `cmd_repo.go:16,139`; `cmd_stats.go:21`. Thin use cases behind them: `internal/app/query/explain.go:79-84`, `internal/app/maintenance/gc_service.go:45-50`, `internal/app/remote/service.go:71-73`.
      - **problem:** The package declares 37 interfaces. Fifteen single-method ports are named in no test, so their only implementation is the use case. The CLI tests run on the real root (`internal/cli/main_test.go`). The standard allows an abstraction only for a real variation or a test boundary. For `query explain` the chain is two interfaces and a struct around one blank check.
      - **fix:** Have the `Deps` families return the concrete `internal/app` types for those fifteen (the CLI may import `app`). Keep an interface where a fake exists (`DocPutter`, `DocGetter`, `IndexSyncer`, `Snapshotter` and the like), and add one when a test first needs it.
      - **earns back:** structure 0.6, compactness 0.2.

   4. **severity: medium** — one adapter spread over eight interfaces and eight fields
      - **location:** `internal/app/maintenance/ports_run.go:26-35,50-52`; `run_service.go:157-190`; declarations at `:195,276,282,353,377,423,453,569`.
      - **problem:** `NewRunService` stores the same `ports.Repo` in eight fields, each typed by a one-step interface that no test or other implementation names.
      - **fix:** Keep one field `repo RepoMaintainer` with its methods declared in `ports_run.go`, and delete the eight names.
      - **earns back:** structure 0.4, compactness 0.2.

   5. **severity: low** — `chain.Source` is a forwarding layer
      - **location:** `internal/app/chain/load.go:5-24,63-76`; `stream.go:143-205`; callers `internal/app/doc/chain.go:31`, `log_service.go:73`, `internal/app/maintenance/snapshot_service.go:150`.
      - **problem:** `streamSource` is the only production `Source`, and it only forwards to `StreamStore`. That is two stacked interfaces for one boundary.
      - **fix:** Change the signature to `Load(ctx, store StreamStore, streamPath, …)` and have the tests fake `StreamStore`.
      - **earns back:** structure 0.3, compactness 0.1.

   6. **severity: medium** — `ReadDoc` is an implicit state machine
      - **location:** `internal/infra/sqliteindex/store.go:448-506`, `576-623`; its comment at `392-447`.
      - **problem:** The retry loop carries `table`, `legacy`, `kept` and `err` across iterations through two switches, one with an empty case. It mixes the read, cache invalidation, registry lookup and legacy detection, and it needs 56 lines of prose to follow.
      - **fix:** Split it into `tableOf(ctx, collection) (table string, legacy bool, err error)` and `readRow(ctx, reader, docID)`. The loop becomes: try the kept statement; on stale or not-own, resolve and retry with a fresh one; return `errReadDocUnstable` after `readDocAttempts`.
      - **earns back:** readability 0.3.

   7. **severity: low** — cryptic signatures
      - **location:**
        - `internal/app/doctor/service.go:165-169`, used at `:541,549,608` (`advise(…, before, after)` with dangling parentheses); the trailing switch at `:614-624`.
        - `internal/infra/gitrepo/index_source.go:141-143,286-307` (`walker **changedTxWalker`, initialised inside).
        - `internal/platform/atomicfile.go:228,297` (`perm, keep, write, err := probe(file)`).
      - **problem:** Compact has become cryptic at these three points.
      - **fix:** Give `advise` one format string with a `%s` for the hint. Make `readStateBatch` a method of a `stateStream{plan, walker, limits}` value. Have `probe` return a small struct. End `checkRemote` with two plain `if` returns.
      - **earns back:** readability 0.3.

   8. **severity: medium** — long functions behind a permissive ratchet
      - **location:** `.golangci.yml:27-40` (74 lines, 51 statements, complexity 36).
        - `internal/infra/gitrepo/objstore/packcompact.go:555` (69 lines)
        - `internal/platform/atomicfile.go:217` (67)
        - `internal/infra/gitrepo/manifest.go:95` (66, complexity 36)
        - `internal/cli/cmd_index.go:313` (61)
        - `internal/infra/gitrepo/tx_read.go:174` (61)
        - `pkg/ledgerdbsdk/index.go:220` (60)
        - `internal/infra/gitrepo/remote/push.go:113` (58)
        - `internal/infra/gitrepo/format_detect.go:113` (57)
        - `internal/app/doc/patch_service.go:74` (55)
        - Over the limit behind `//nolint`: `internal/testutil/apirender/apirender.go:103,522`, `internal/testutil/testutil.go:154`.
      - **problem:** About 79 of 1,469 functions exceed 40 code lines and 27 exceed 50. The limits record the worst case, not the standard. `parseManifestFields` is a `switch` with four flags where the standard asks for a table.
      - **fix:**
        - `parseManifestFields`: a table of key and setter, with "bad" derived from the keys whose last value failed.
        - `OverwriteFilesAtomic`: split into stage, rename, remove and sync-directories.
        - `WalkStreamTxs`: split the resumed walk from the head walk.
        - Lower the limits after each split, towards 50 / 35 / 20.
      - **earns back:** readability 0.5, organization 0.3.

   9. **severity: low** — nanosecond optimisations on I/O-bound paths
      - **location:**
        - `internal/app/doc/service.go:279-283` repeats the first-byte test of `internal/domain/names.go:114-115`.
        - The state-entry read is written twice (`get_service.go:80-94`, `patch_service.go:146-160`) for "6 to 9 ns in 880".
        - `internal/app/remote/service.go:367-387` branches twice on a nil `progress` to save one closure around a network fetch.
        - `internal/app/doc/revert_service.go:218-228` (16 bytes); `internal/wire/process.go:57-71` (224 bytes of code).
        - The opposite case: `internal/infra/gitrepo/maint/orphans.go:18-24` is a start-up map, against the rule argued at `internal/app/doctor/service.go:46-47` and `internal/cli/errors.go:123-129`.
      - **problem:** Duplicated rules and odd shapes are defended by measurements over an in-memory store. The real path is git I/O, where they are noise, and the numbers in the comments will go stale.
      - **fix:** Keep only what `bench/gate.conf` can observe. Fold the rest into one helper or a plain call. Move the measurements out of doc comments into the benchmark or the commit message. Make `orphanKinds` an array.
      - **earns back:** readability 0.4, compactness 0.3, comments 0.3.

   10. **severity: low** — trivial helpers with one caller
       - **location:** `internal/cli/helpers.go:21`; `usage.go:40,78`; `autosync.go:113` (named `autoPush`, but it is `ledgerdb push`); `cmd_serve.go:788`; `internal/infra/gitrepo/tx_store.go:646`; `tx_read.go:378`; `tree_edit.go:83` (a forwarder); `internal/domain/names.go:150,181`; `pkg/ledgerdbsdk/index.go:304`.
       - **problem:** The standard says no single-use helpers. A textual reference count finds about 99 unexported functions of six lines or fewer with a single production reference, most with a comment longer than their body.
       - **fix:** Inline the one- to three-line ones at their call site, with a short comment where the name carried meaning.
       - **earns back:** compactness 0.4.

   11. **severity: medium** — the comment contract is applied unevenly and padded
       - **location:**
         - Missing on the function: `internal/infra/packread` (47 of 58), `gitrepo/objstore` (66 of 89), `sqliteindex` (45 of 65), `internal/app/dr` (22 of 28).
         - Repeated boilerplate: `internal/domain/config.go:36,48,66,101,113,128`; `internal/app/index/service.go:84,161,255,291,340,369`.
       - **problem:** A scan of the function comments (test support, `bench` and `tools` excluded) finds 705 of 1,355, or 52%, with no concurrency statement on the function. Meanwhile "Concurrency: pure; safe from any goroutine" appears 115 times and "Concurrency: see X" 143 times. Either the standard is unmet for half the code, or about 260 lines are noise.
       - **fix:** Write the rule in `CONTRIBUTING.md`: the package or type states concurrency, and a function states it only when it differs. Then apply it both ways, deleting the repeated lines and adding statements where a function does differ.
       - **earns back:** comments 0.7, compactness 0.3, readability 0.2.

   12. **severity: low** — comment mass, walls of prose, drift
       - **location:**
         - Walls: `internal/platform/atomicfile.go:164-216`; `internal/infra/sqliteindex/store.go:392-447`; `internal/app/doc/service.go:20-47`.
         - Broken wrapping: `internal/app/doc/patch_service.go:49-50,60-62`; `delete_service.go:37-39`; `internal/infra/gitrepo/tx_read.go:91`; `internal/platform/doc.go:17`.
         - Drift: `internal/platform/doc.go:3-6,13-17` describes `ConfigureLogger` as the live path, while `logger.go:71-73` says only tests call it.
       - **problem:** There are 23,365 comment lines for 27,953 code lines, and 28% of functions have a comment longer than their body. Contract, history, rejected alternatives and test names (79 citations in non-test, non-testutil code) share one paragraph, so the code does not read at first pass.
       - **fix:** Limit a function comment to purpose, requires and guarantees, errors and cost, as short lists. Move rationale beyond a few lines to the package comment. Re-wrap, and correct `platform/doc.go`.
       - **earns back:** readability 0.5, comments 0.6.

   13. **severity: low** — file layout differs between sibling packages
       - **location:** `internal/app/doctor/service.go` (741 lines: package comment, facts, thresholds, remedies, service, checks); `internal/app/migrate/service.go` (435 lines, everything); `internal/app/integrity/ports.go:102-125` (errors); `internal/app/maintenance/run_service.go` (eight ports, beside `ports.go` and `ports_run.go`). The package comment sits outside `doc.go` in `internal/cli/execute.go`, `internal/app/chain/chain.go`, `pkg/ledgerdbsdk/client.go`, `internal/wire/process.go` and `internal/infra/txv3/codec.go`.
       - **problem:** Twenty packages follow `doc.go` / `types.go` / `errors.go` / `ports.go`, and these do not.
       - **fix:** Apply one layout. For doctor: `doc.go`, `types.go`, `remedy.go`, `checks.go`, `service.go`.
       - **earns back:** organization 0.5.

   14. **severity: low** — contributor documentation and Makefile drift
       - **location:** `CONTRIBUTING.md:44-47,52,55,59-60,78`; `Makefile:11-13,41-66,78-112`; the standard lives only in `docs/refactor/PLAN.md` §5.
       - **problem:**
         - It claims a CGO-bundled libsqlite, but the module uses `modernc.org/sqlite` and releases build with `CGO_ENABLED=0`.
         - It gives `./bin/ledgerdb`, but the Makefile writes `build/ledgerdb`.
         - It describes a "C-shared core library", but the target is `-buildmode=shared` of a package whose only symbol is `Execute`, with no consumer in the tree.
         - It refers to `tests/README.md`, which does not exist.
       - **fix:** Correct the four statements. Drop `build-core*` and the library install. Move the code standard into `CONTRIBUTING.md`.
       - **earns back:** organization 0.5.

   15. **severity: low** — process-global state
       - **location:** `pkg/ledgerdbsdk/client.go:47-74`; `internal/cli/root.go:363-365` with `internal/wire/core/process.go:102,143-145`; `internal/infra/gitrepo/objstore/durability.go:103`.
       - **problem:** The SDK process singleton is never closed, so pack files stay open for the life of the host program. The CLI installs the default logger so that a hook in the composition root can log through it, which is a hidden dependency. `PlatformOps` is an exported, assignable variable.
       - **fix:**
         - SDK: count clients, and when the count reaches zero close pack descriptors after a grace period, cancelled by the next `New`. This needs no API change.
         - Logger: hand it to the process explicitly and have `CompactionFailed` use it.
         - `PlatformOps`: return it from a function.
       - **earns back:** quality 0.3.

   16. **severity: low** — write-through policy lives in the driving adapter
       - **location:** `internal/cli/cmd_serve.go:318-331,751-773`, beside `maintenanceapp.DuePolicy` at `:336,866-886`.
       - **problem:** Two of serve's three resident policies are use-case values. The write-through decision and its backoff are fields and branches of the CLI server.
       - **fix:** Add an `indexapp` policy value with `Due(head, wrote)` and `Ran(result, err)`. Serve keeps only the I/O.
       - **earns back:** structure 0.2.

   17. **severity: medium** — the split git packages are tested through their parent
       - **location:** statement coverage of each package's own tests: `gitrepo/remote` 29.5%, `gitrepo/maint` 56.6%, `gitrepo/gitexec` 69.6%, `gitrepo/objstore` 69.9%, `internal/wire/core` 60.9%, against `gitrepo` 86.6%. Exports kept for the parent's tests: `objstore/packwrite.go:86-90`, `remote/push.go:419-422`.
       - **problem:** A change in `remote` or `objstore` is caught only by the parent's long suite, and symbols stay exported for it.
       - **fix:** Move or add tests beside the code: push, fetch and clone against a local bare origin with a fake `gitexec.Program`; ref-lock takeover; orphan packs. Then unexport what only the parent's tests needed.
       - **earns back:** tests 0.5.

   18. **severity: low** — few fuzz targets for the parsers
       - **location:** only `internal/infra/packread/reader_test.go:726,740` and `internal/infra/txv3/differential_test.go:66`. None for `internal/infra/gitrepo/manifest.go:95`, the cursors (`internal/app/doc/cursor.go`, `pkg/ledgerdbsdk/index.go:324`), `internal/cli/cmd_serve.go:559,585`, `internal/infra/packread/idx.go`, or archive entry names (`internal/app/dr/archive.go`).
       - **problem:** These parsers read damaged or hostile bytes.
       - **fix:** Add a `Fuzz*` for each that asserts no panic and, where an encoder exists, a round trip.
       - **earns back:** tests 0.2.

   19. **severity: low** — test leftovers
       - **location:** `internal/infra/gitrepo/sync_concurrency_test.go:126-149`; the same file at `:147` and `durability_gaps_test.go:69`; `internal/app/doc/service_test.go:64-110`.
       - **problem:** The skip probe's own comment says it cannot fire. Two failure texts name `updateRefCAS` and `errDurabilityUnknown`, which no longer exist. Four consecutive tests repeat the same constructor literal.
       - **fix:** Delete the probe, correct the two texts, and build the service in one helper.
       - **earns back:** tests 0.2.

### Reviewer C

**1. Score: 7.6 / 10**

Basis: the gate is green on this snapshot (`gofmt -l`, `go vet`, `go build`, `go test -race ./...` and `golangci-lint` all clean), and layering is enforced by `internal/archtest`. Functions are short: 36 of about 1,310 reach 45 code lines. The deductions come from two data-integrity holes in the write path, a group of places where the code does not do what its comments guarantee, avoidable cost on the read and write hot paths, and abstraction and test-only code the standard forbids.

Method: every non-test file was read. I ran four scratch reproductions through `go test -overlay` and throwaway programs (items 1, 4, 8, 21, and the padded path in 25), plus two allocation profiles. Everything else is from reading the cited lines. All scratch files lived outside the export and were removed; the export is unchanged.

Two rule deviations by sub-readers: one `grep` touched the Go module cache (the figure it returned is not used here), and one `ls` listed the scratchpad root (nothing was read).

**2. Sub-scores**

| Sub-score | Score | Deductions explained by |
|---|---|---|
| quality | 7.2 | #1–#8, #12, #16–#26, #28 |
| structure | 8.3 | #13, #27, and the error class that stops below the drivers in #3 |
| organization | 8.3 | #14, #15, #31 |
| readability | 7.6 | #29, #30, #31 |
| compactness | 7.2 | #13, #14, #30, #31, #33 |
| comments | 8.0 | #29, and the false guarantees inside #2–#6, #10, #18–#20 |
| tests | 8.5 | #15, #34, the missing cases of #1, #3, #4, #6, #8, and the pins of #2, #12, #18 |

**3. Recommendations**

Paths are relative to the export directory.

**1. [high] An append-mode write silently replaces an existing transaction file**
- Location:
  - `internal/infra/gitrepo/tx_store.go:286-303,849-851` (file name is `<UnixNano>_<op>.txpb`)
  - `internal/infra/gitrepo/tx_store.go:355-361` (only the head hash is checked)
  - `internal/infra/gitrepo/tree_edit.go:220-223` (a base entry an edit names is replaced)
  - `internal/app/doc/service.go:143` (the timestamp is `clock.Now()`)
- Problem: two consecutive same-op writes of one document with equal nanoseconds put the second blob at the first one's path. Reproduced with a scratch test: both puts are acknowledged, the stream holds one tx file, and the second's `ParentHash` names a transaction no longer in the tree. `doc log`, revert, truncate, snapshot and `integrity verify` then fail for that document (missing tx).
- Trigger: a wall clock coarser than a write (Windows system time advances in ticks) or a clock stepped back onto an earlier value. It is not reachable on Linux or macOS with a normal clock.
- The hazard is known elsewhere: the sync writer stamps strictly later (`internal/app/remote/integrate.go:298,320-327`), and the test helper adds an offset "that keeps their timestamps, and so their tx file names, apart" (`internal/infra/gitrepo/sync_test.go:193-201,224`).
- Fix: in `commitTx`, for non-amend writes, refuse with a retryable conflict when `base.tree` already holds `tx/<name>`. Have the document writer stamp later than the head where it holds the head transaction. Add a fixed-clock double-write test.

**2. [high] A compaction triggered by a relaxed write deletes durable packs behind an unflushed merged pack**
- Location:
  - `internal/infra/gitrepo/tx_store.go:119-123`
  - `internal/infra/gitrepo/packcompact.go:41-74`
  - `internal/infra/gitrepo/objstore/packcompact.go:427-431,448-453`
- Problem: the merge flushes "as the triggering write did", but the rollup is chosen by size and includes packs that earlier full or ordered writes (of any process) made durable. With `sync=false` the merged pack is never written out and the sources are unlinked at once. A power loss can lose acknowledged history.
- Contract broken: relaxed is documented as "may lose the latest writes" (`internal/domain/durability.go:34-38`).
- Pinned as it is: `internal/infra/gitrepo/compaction_durability_test.go:33-37,58` ("Open decision, not a verdict") and `compaction_registry_test.go:258-260`.
- Fix: a merge that deletes its sources always writes out pack and index, barriers and flushes the pack directory first (about once per 24 writes). Alternatively, keep the sources of an unsynced merge until a synced merge or maintenance. Change the two tests on purpose.

**3. [medium] A committed write whose final flush failed loses its result and its class above the adapter**
- Location:
  - `internal/infra/gitrepo/tx_store.go:100-106,116-124` (returns the result beside `ErrDurabilityUnknown`)
  - `internal/app/doc/service.go:212-214` (zeroes it)
  - `internal/app/remote/service.go:376-379` (zeroes it and skips the sync)
  - `pkg/ledgerdbsdk/doc.go:345-348`
  - `internal/infra/gitrepo/objstore/refupdate.go:46` (the sentinel's only home)
  - `internal/cli/errors.go:130-200` (no row for it)
  - `internal/infra/gitrepo/sync_integrate.go:180-182` and `sync_fetch.go:173` (report main as not moved)
- Problem: the store's guarantee ("the caller is told what main holds now") has no consumer. The CLI and SDK report a committed write as a plain failure: exit 1, no commit, no `committed: true`. A retry applies a non-idempotent patch twice.
- False comments: "Nothing is written after an error" (`internal/app/doc/service.go:260`, `delete_service.go:41`).
- Test gap: only the adapter is tested (`internal/infra/gitrepo/durability_gaps_test.go:27-114`).
- Fix: put the sentinel in `domain` and have `objstore` wrap it with the same text. Return the result with it from `writer.commit`, `WriteThenSync` and `withAutoSync`. Add a "committed, not retryable" class in the CLI and an SDK match. Have `MoveMain` and `fastForwardMain` return the tip with it. Add tests at use-case and driver level.

**4. [medium] `query explain` can delete rows and create files**
- Location: `internal/infra/sqliteindex/explain.go:27-31,58-72`; the same promise at `internal/app/query/explain.go:9-10,44-45`; test `internal/infra/sqliteindex/explain_test.go:210-228`.
- Problem: the guarantee "nothing is created … and nothing is written" rests on `query_only`, which a later statement can switch off. Reproduced:
  - `SELECT 1; PRAGMA query_only = 0; DELETE FROM tasks` emptied the table.
  - `SELECT 1; ATTACH DATABASE '<dir>/other.db' AS o; …` created the file.
  - Both returned "explain takes one statement".
- `TestExplainQueryPlanWritesNothing` tries only bare DELETE, CREATE and DROP, so it gives false assurance.
- Fix: refuse a second statement before running anything (scan for `;` outside strings and comments), or open the file read-only (`mode=ro`). Add the two queries to the test.

**5. [medium] A signal during `maintenance gc` or `maintenance run` releases the exclusive lock while git keeps running**
- Location:
  - `internal/cli/execute.go:62-73` (no signal handling; "which every write is built to survive")
  - `internal/cli/cmd_maintenance.go:48-52`, `cmd_maintenance_run.go:65-71`
  - `internal/infra/gitrepo/gc.go:45-49,84-103`
  - `internal/infra/gitrepo/objstore/repolock.go:37` (flock on a close-on-exec descriptor)
  - `internal/infra/gitrepo/gitexec/gitexec.go:293` (no `ExtraFiles`)
- Problem: SIGTERM to ledgerdb alone (`timeout`, a supervisor) drops the lock while `git gc --prune=…` continues. Writers then run in exactly the state `gc.go` says must never happen.
- Fix: wrap the context of these two commands in `signal.NotifyContext`, as `index watch` does (`internal/cli/cmd_index.go:336`). Pass the lock descriptor to the child to cover SIGKILL.

**6. [medium] The system-git fetch fallback leaves fetched objects unflushed, then main is moved onto them "durably"**
- Location: `internal/infra/gitrepo/remote/push.go:449-452`; `internal/infra/gitrepo/remote/fetch.go:83-84,141-151,227-250`; `internal/infra/gitrepo/sync_integrate.go:149-152`.
- Problem: `git fetch` unpacks small transfers into loose objects (git's default unpack limit), which git does not fsync by default. `flushNewPacks` looks only at new `.pack/.idx/.rev` files. The comments claim "the packs the fetch wrote are flushed before it returns". This rests on git's defaults as I know them; I did not run it.
- Also: directory-flush errors are dropped before main moves, even at full durability (`internal/infra/gitrepo/sync_durability.go:65-70`, `remote/fetch.go:247-249`).
- Fix: pass `-c fetch.unpackLimit=1` (or the existing `FsyncObject` extra) on the fallback. Return directory-flush errors at full durability. Add a flush-count test for the fallback.

**7. [medium] The repository handle: an uncancellable wait, held across git runs, never evicted**
- Location:
  - `internal/infra/gitrepo/repocache.go:94,121` (`handle.mu.Lock()` with no context)
  - `gc.go:92-103`, `maintenance.go:141-147`, `stream_list.go:142-144` (held through git gc, repack and whole scans)
  - `sync_durability.go:49-64` (per-object flush loop with no ctx check)
  - `runtime.go:53-54`; `pkg/ledgerdbsdk/client.go:70-74,249-266` (handles live as long as the process, with no way to release one)
- Problem: in `serve` or an SDK process, every read of a repository waits past its deadline while maintenance runs. An embedder with many repositories grows in descriptors and caches without bound.
- Fix: make the handle a one-slot channel and give `acquireRepo` a context. Outside Windows, release the handle before running git. Bound the cache (LRU, or close idle handles).

**8. [medium] A history-mode index stalls for good after the SDK's own `Sync` replays a local commit**
- Location: `pkg/ledgerdbsdk/index.go:453-458` (`AllowReset` only in amend mode); `internal/app/index/types.go:195-206`; `internal/infra/gitrepo/index_source.go:63-67`; `internal/infra/gitrepo/sync_replay.go:15-17`.
- Problem: reproduced by a scratch run. Append repository, `IndexModeHistory`, Put, `SyncIndex`, `Sync` (Replayed=1): every later `SyncIndex` returns "last indexed commit not found in repo". The SDK has no rebuild option and no sentinel for it; a watch only reports it on the optional error channel.
- Fix: restart from the merge base, or allow the reset when the recorded commit left main through a replay. Map the error to an SDK sentinel. Add the test.

**9. [medium, performance] A document read decodes every entry of every tree on its path**
- Location: `internal/infra/gitrepo/tx_read.go:64-88`; `internal/infra/gitrepo/tx_store.go:564-570,659-669` (`readTreeFile` goes through go-git's `Tree.File`).
- Measured on the gate's own benchmarks (warm SDK reads):

  | Benchmark | B/op | allocs/op |
  |---|---|---|
  | `BenchmarkGetSharded` | 52,044 | 1,250 |
  | `BenchmarkGetFlat` | 305,691 | 4,274 |

- `Tree.Decode` and its callees are 90% of the bytes allocated under `LoadHeadTx` (613 of 680 MB in the profile).
- Fix: find the one entry by scanning the raw tree bytes (`<mode> <name>\0<20-byte id>`) that `packread` already returns, or cache decoded trees by hash in the handle. Add `allocs/op` of both benchmarks to the gate.

**10. [medium, performance] Avoidable work on every write**
- Location and measurement (`BenchmarkPutTxDurability/relaxed/1KiB`: 686 KB/op, 3,162 allocs/op):
  - `internal/infra/gitrepo/objstore/packcompact.go:567`: a 256 KiB `bufio.Reader` per source pack, whatever its size. It is 41% of all bytes allocated per write. The cost line at `:552` ("Space: O(L)") is wrong.
  - `internal/infra/packread/pack.go:307-322`: the inflate readers are kept per pack file, but every write makes a new pack, so each is allocated again (about 63 KB per write).
  - `internal/infra/gitrepo/tx_store.go:487-498`, `:456` and `objstore/refupdate.go:190`: main is read three times per attempt.
  - `tx_store.go:512` and `objstore/repolock.go:136`: two stats of the git directory.
  - `objstore/refupdate.go:173,554` and `packwrite.go:210`: three `MkdirAll` per write.
  - `repocache.go:690-725`, `packread/reader.go:520-548` and `objstore/packcompact.go:134-146`: `objects/pack` is listed by three independent detectors (about 8% of bytes per write in `ReadDir`/`lstat`).
- Fix: size the buffer to `min(256 KiB, pack size)` or reuse one reader in `writeMergedPack`. Move `br`/`zr` to the `Reader`. Let `ReadRef` report the empty loose ref. Keep one pack-directory detector and feed the compaction trigger from it.

**11. [medium, performance] `serve` write-through reopens the sidecar and reloads the manifest on every write**
- Location: `internal/cli/cmd_serve.go:834-854`; `internal/wire/index.go:31-41`; `internal/infra/sqliteindex/violations.go:61-71` and `store.go:306-311` (a new Store vouches for nothing, so the first transaction per collection runs a full `GROUP BY` per unique spec).
- Problem: each mutating request pays a db.yaml parse, `sql.Open`, pragmas, the schema check, an O(rows) duplicate scan, and a checkpoint on close. `bench/gate.conf` has `ServeDocGet` only.
- Fix: keep one Store open for the life of `serve` (drop it on a failed sync, close it at shutdown). Add `BenchmarkServeDocPutIndexed` to the gate.

**12. [medium, pinned behaviour believed to be a bug] Deep verify does not see a missing state entry, nor a state entry without a stream**
- Location: `internal/app/integrity/verify_service.go:549-556` (no branch for a nil state); `internal/infra/gitrepo/stream_list.go:274-278,370-372` (walks `documents/` only); pinned by `internal/app/integrity/scan_test.go:288`.
- Problem: the index is built from `state/` (`internal/infra/gitrepo/index_source.go:196-203`). Such a document is absent from the sidecar, or indexed with no history, while `integrity verify --deep` and restore's verify pass.
- Fix (for the owner to decide, since it is pinned): when the scanned commit has a `state/` root, walk both sides and report `state_mismatch`.

**13. [medium, structure] Interfaces and layers with no variation and no test boundary**
- Location:
  - `internal/cli/deps.go:66-75` and 18 single-method ports no test fakes: `DocPatcher`, `DocDeleter`, `DocReverter`, `DocLogger`, `Initializer`, `Cloner`, `StatusReader`, `ManifestRepairer`, `SchemaEnforcer`, `QueryExplainer`, `GarbageCollector`, `MaintenanceRunner`, `Backuper`, `Restorer`, `BlobInspector`, `IntegrityVerifier`, `StatsReader`, `Differ`.
  - `internal/app/maintenance/run_service.go:157-191` and `ports_run.go:25-34`: eight port fields all filled from one adapter.
  - Use cases that only forward: `internal/app/repo/status_service.go:35-45`, `internal/app/maintenance/gc_service.go:45-50`, `internal/app/query/explain.go:56-84`.
  - Forwarders: `internal/infra/gitrepo/forget_repo.go:18-20`, `repolock.go:18`, `internal/infra/hash/sha256.go:31`, `internal/infra/txv3/codec.go:44-60`, `internal/cli/root.go:68-70` with `tree.go:16-18`.
- Fix: return the concrete use case where nothing fakes it. Use one `repo` field in the run service. Let the driver call the port for status and gc (keeping the pinned error order). Delete the forwarders.

**14. [medium, compactness] About 30 production symbols exist only for tests, and some cost the hot path**
- Location:
  - Domain and chain: `internal/domain/hds.go:55-64`, `internal/domain/sync.go:70-75`, `internal/app/chain/follow.go:108,167-174,218-226`, `internal/app/chain/stream.go:70-77`.
  - Adapters: `internal/infra/ident/ulid.go:50-58`, `internal/infra/filesystem/migration_files.go:77-110`, `internal/infra/packread/reader.go:49-54,179-181`, `internal/infra/sqliteindex/open.go:38-45`, `internal/platform/logger.go:55-84`, `internal/infra/gitrepo/objstore/durability.go:69-71,359-365`, `internal/infra/gitrepo/manifest.go:407-409`, `maintenance.go:344-348`, `runtime.go:201-222`.
  - CLI: `internal/cli/root.go:193-241`, `errors.go:300-309`, `execute.go:109-112,157-159`.
  - Use cases: `internal/app/migrate/service.go:123-131`, `internal/app/dr/types.go:85-95`, `internal/app/integrity/ports.go:107-112`.
- Hot-path cost: one SHA-256 of the whole document per patch only to fill `StateTxHash` (`internal/app/doc/patch_service.go:173-186`), read counters on every object read (`internal/infra/gitrepo/repocache.go:309-310,384,423`), and `CommandPath()` per invocation.
- Fix: move each to `export_test.go` or `internal/testutil`; let the tests count and hash in their own closures. No test is deleted.

**15. [medium, tests and organization] Tests did not move with the packages split from `gitrepo`**
- Own-package coverage against coverage from the parent's tests (measured):

  | Package | Own tests | Parent's tests |
  |---|---|---|
  | `remote` | 29.5% | 82.0% |
  | `maint` | 56.6% | 82.9% |
  | `gitexec` | 69.6% | 92.4% |
  | `objstore` | 69.9% | 79.4% |

- Side effect: names exported only for another package's tests (`objstore/packwrite.go:86-90`, `objstore/packcompact.go:93-97`, `remote/push.go:28-35,426,449`, `gitexec/gitceiling_darwin.go:16-18`).
- Fix: move those tests beside the code and unexport what only they needed.

**16. [low] The stale ref-lock ownership check runs before the steps it should guard**
- Location: `internal/infra/gitrepo/objstore/refupdate.go:249-263,318-320,330`.
- Problem: the check uses the time at entry and precedes the barrier and the reflog append. A writer stalled 30 s inside `Commit` (SIGSTOP, a hung flush) can rename another writer's lock over main. The comment calls the window "microseconds".
- Fix: keep the lock descriptor open and `fstat` it (`nlink > 0`) right before the rename, unconditionally. Or hold `flock` on the lock file so a live writer is never taken over.

**17. [low] A pack merge trusts what it never verified, then deletes the sources**
- Location: `internal/infra/packread/idx.go:396-439` (the index's own checksum is never read); `internal/infra/gitrepo/objstore/packcompact.go:576-587` (no `end <= dataEnd` check before `make([]byte, size)`); `:606-617` (resolved deltas stored under `e.Hash` without rehashing).
- Problem: a damaged id table is copied into a pack with fresh, valid checksums. A damaged offset can allocate up to 2 GiB, or panic in the compaction goroutine, which has no recover.
- Fix: verify the index trailer, bound `end`, rehash resolved objects, each failing as `mergeSourceError`. Add tests that damage a source index.

**18. [low] The atomic file writers**
- Location: `internal/platform/atomicfile.go:310-312`; `:128,256,267`; `internal/infra/gitrepo/collection.go:189-195,220`.
- Problems:
  - When the file already holds the bytes, the writer returns nil with no flush. That contradicts `internal/infra/gitrepo/persist.go:20-25` (pinned by `TestOverwriteFileAtomicWritesNothingWhenNothingChanges`).
  - It uses `os.Rename`/`os.Remove` where the package has `RenameShared`/`RemoveShared` (Windows, while another process reads db.yaml).
  - The policy directory is created with no flush under full durability.
- Fix: flush file and directory when `persist.Dir != nil` even if equal; use the sharing helpers; write out new parent directories.

**19. [low] Backup and restore**
- Location and problems:
  - `internal/infra/backupfile/backup.go:69-99` against `internal/app/dr/backup.go:159-172`: all roots are listed before db.yaml is read, so "a name in db.yaml without its files … cannot happen" is not established.
  - `backup.go:197-203`: `hold` accepts a short read, which the on-disk path refuses.
  - `backup.go:267` and `restore.go:127-179,436-453`: the directory-flush error is dropped, and nothing restore writes is flushed.
  - `restore.go:263-310`: no size bound on staged entries.
  - `doc.go:24-26` contradicts `restore.go:86-89`.
  - `internal/infra/gitrepo/bundle.go:52`: a repository with no commits has no handling and no test.
  - `backupfile/files.go:134` and `internal/app/dr/archive.go:119`: `invalidf` exists twice and flattens the cause, so an I/O error reads as an invalid backup.
- Fix: read db.yaml before walking the other roots; fail on a short or grown read; fsync what restore installs; cap entries; make `invalidf` one helper that wraps the cause.

**20. [low] Index sync edges**
- Location and problems:
  - `internal/app/index/service.go:513-530` with `doc.go:50-56`: two overlapping multi-batch state syncs record the same intermediate state. If the older one dies, stale rows stay with no signal.
  - `service.go:693-702`: the state is checked only after the work, so a lost race surfaces as `ErrMissingDocument` and not as a retry.
  - `service.go:686-715`: `withUnit` has no deferred rollback, so a panic leaves `BEGIN IMMEDIATE` open.
  - `internal/infra/sqliteindex/store.go:397-401,540-550` against `tx.go:112-163` and `schema.go:166-183`: reads adopt a registry-less `collection_<name>` table, writes treat the name as taken, and the migration never registers it.
  - `violations.go:231-234,279-283,308-330`: the incremental refresh re-evaluates every recorded violation, while the comment says "O(changed documents)".
  - `violations.go:136-138,151-161`: the Store can vouch for specs it did not refresh.
- Fix: a per-run token in the batch transaction; a check-only `SetState` when fill fails; a deferred rollback; register legacy tables in the migration or delete the legacy branch; restrict the recorded side to changed documents.

**21. [low] `serve` and the one-shot driver**
- Location and problems:
  - `internal/cli/cmd_serve.go:457-478`: with pipelined requests, `lines` and `stop` are both ready and Go picks at random. A scratch run answered more than the in-flight request in 62 of 100 trials, against the claim at `:401-403`.
  - `:866-886`: a panic in idle maintenance kills the process.
  - `:780-782`: the write-through is skipped after a mutating command that exited non-zero but changed index specs.
  - `:115,405-408`: the guard lists stdin devices only, while the comment promises stdout purity.
  - `internal/cli/execute.go:132-161`: a panic exits 2, the validation code.
  - `cmd_index.go:149-151` and `cmd_serve.go:845-847`: the sidecar's close error is dropped.
- Fix: a non-blocking check of `stop` and `ctx` before the blocking select; recover in `maybeMaintain` and in `runInvocation`; drop `Code == 0`; join the close error.

**22. [low] Sync**
- Location and problems:
  - `internal/app/remote/integrate.go:75-86`, `internal/infra/gitrepo/sync_replay.go:125-134,243`, `sync_integrate.go:225-246`: under `fail`, every attempt rewrites all local-only commits with new hashes and can add a conflicts ref that nothing deletes.
  - `sync_history.go:341-343` (by reading, not run): the amend-mode base falls back to a tracking ref that an earlier fetch may have advanced past what main was built on, so `ours` can publish stale documents.
  - `remote/fetch.go:59-71`: the fetch lock is process-local, while the hazard it names exists between CLI processes.
  - `sync_tree.go:87-121` with `sync_replay.go:76`: lookups are linear per unit and the cache clears wholesale; the stated bound is wrong.
  - `remote/push.go:81-82` against `:162`: the fallback does not require `expected`.
  - `index_source.go:429`: re-walks from the root per changed file.
- Fix: write the replayed chain only after `settle` passes; record the integration base in a ref; take a file lock around fetch; index cached trees by name; correct the comments.

**23. [low] `diff`**
- Location: `internal/app/stats/diff_service.go:151-181,214-219,243-268,288-292`; `internal/infra/gitrepo/stats.go:429`.
- Problem: it walks all history for refs one commit apart and orders by timestamp, not by chain. It applies `--limit` while ranging over a map, so the cut is nondeterministic. It reads `state/` too, so a patched document gets an arbitrary hash.
- Fix: diff the `documents/` trees of the two commits and take each changed stream's head; sort before cutting.

**24. [low] `migrate apply` rewrites a stale copy of db.yaml with no lock**
- Location: `internal/app/migrate/service.go:192,214-224`; `internal/infra/gitrepo/store.go:233-243`.
- Fix: reload the manifest before each write and change only `AppliedMigrations`, or do the read-modify-write under the repository lock.

**25. [low] SDK edges**
- Location and problems:
  - `pkg/ledgerdbsdk/client.go:161,169`: db.yaml is read through the untrimmed path. A scratch run with a padded `RepoPath` opened a flat/amend repository as sharded/append and wrote into it.
  - `index.go:581-584`, `client.go:311`, `doc.go:96-97`: errors can only be matched by text; `domain.ErrRepoBusy` has no SDK match.
  - `client.go:130-132`: a client made before the repository exists keeps the defaults for life.
  - `index.go:359-365,443-446`: `Close` racing a read yields the driver's "database is closed".
  - `client.go:169` to `internal/infra/gitrepo/format_detect.go:85,113`: without db.yaml, `New` samples the format on every call.
- Fix: pass the trimmed path; wrap as `pushConflict` already does; resolve lazily; memoise detection per (path, main tip).

**26. [low, pinned behaviour believed to be a bug] `get` after a patch names a transaction that is not in the stream**
- Location: `internal/app/doc/get_service.go:84-93`; `types.go:7-13`; pinned by `read_characterization_test.go:140-182`.
- Problem: the hash is the state entry's MERGE, so `doc revert --tx-hash <it>` answers "transaction not found" and it never appears in `doc log`.
- Fix: none requested; for the owner to decide whether to record this for main.

**27. [low, structure] Holes in the rules the architecture test enforces**
- Location and problems:
  - `internal/archtest/archtest_test.go:77-80,97-100`: `time.NewTimer`/`Sleep` and `math/rand` are allowed in use cases, and used at `internal/app/index/watch.go:178,192` and `internal/app/remote/service.go:276,282`.
  - `internal/cli/cmd_serve.go:279-282,383,387`: the driver builds a use-case value with its own clock, which makes `internal/wire/process.go:73-76` false.
  - `internal/cli/root.go:363-365` and `internal/wire/core/process.go:143-145`: `slog.SetDefault` is the channel between layers (mutable global state).
  - `pkg/ledgerdbsdk/client.go:70-74`: a process singleton.
  - `internal/infra/sqliteindex/violations.go:83`, `internal/infra/gitrepo/tx_store.go:722,740`: the wall clock is read directly in adapters.
- Fix: add the timer and random rules with one sleeper port; build `DuePolicy` in `wire`; pass the logger explicitly; inject the clock.

**28. [low] Errors, contexts and partial failure**
- Location and problems:
  - `internal/infra/gitrepo/tx_read.go:82-84`, `tx_store.go:541`, `tx_read.go:278`, `sync_tree.go:245`, `stream_list.go:434`: one corruption (HEAD names a missing file) has three classifications, two with no sentinel and no `%w`.
  - `tx_read.go:79`, `tx_store.go:537`: HEAD content is joined as a path, so `../` leaves the stream.
  - `objstore/packcompact.go:106,349-353`: bare errors.
  - `maintenance_record.go:16,34`, `internal/infra/filesystem/migration_files.go:47,73`, `internal/infra/backupfile/restore.go:37,411`: a context is accepted and ignored on I/O.
  - `objstore.UpdateRef`, `Batch.Publish` and `maint.RemoveOrphanPacks` take no context; `internal/infra/telemetry/metrics.go:572` calls `net.Listen` without one.
  - `gitexec/gitexec.go:300-301`: git's output is captured without bound.
  - `truncate.go:154-181`: a failure leaves a stray backup branch per attempt.
  - `store.go:134-150`: a failed init leaves a half-configured repository.
  - `packcompact.go:262-275` against `runtime.go:275-277`: `Close` runs a pending round in full under a fresh context.
  - `gc.go:87`, `truncate.go:92`: the unlock error is dropped.
- Fix: one wrapped sentinel; accept only `tx/<plain name>`; honour or remove the contexts; cap the capture; order truncate's writes so nothing is left on failure.

**29. [low, comments] Claims the code contradicts, and noise**
- False or stale, besides those in #2–#6, #10, #18–#22:
  - `internal/infra/gitrepo/objstore/refupdate.go:79-80` (order of reflog and rename)
  - `objstore/durability.go:313`
  - `internal/infra/gitrepo/packcompact.go:20` ("returns the number of packs it deleted")
  - `manifest.go:398-399`
  - `internal/app/remote/service.go:100-102`
  - `internal/buildinfo/buildinfo.go:89-90`
  - `internal/cli/deps.go:71-75`
  - `stream_list.go:473-475` and `sync_tree.go:104-106` describe go-git's `FindEntry` in incompatible ways
- Missing cost lines: 15 of 17 functions of `internal/wire/core` (`repo.go:48-122`, `process.go:88-113`); `internal/infra/gitrepo/tx_store.go:736`.
- Noise: 81 test names and 21 benchmark diaries in production comments (for example `internal/app/doc/revert_service.go:215-224`, `get_service.go:65-71`, `service.go:43-45,158-162`). "Concurrency: pure; safe from any goroutine" appears 110 times. Each command's godoc restates its `Long` help (`internal/cli/cmd_doc.go:33-47` against `:53-63`).
- Fix: correct each claim with its finding. State package-wide facts once in the package comment. Keep test names and measurements in the tests and benchmarks.

**30. [low, readability] Micro-optimisations that are cryptic for nanoseconds, while #9 and #10 stand**
- Location:
  - `internal/app/doc/service.go:279-283`: repeats the first-byte test of `internal/domain/names.go:115` inline.
  - `internal/app/doc/get_service.go:80-94` and `patch_service.go:146-160`: the same read written twice for "6 to 9 ns in 880".
  - `revert_service.go:215-228`: a struct packed to save 16 bytes.
  - `internal/app/integrity/verify_service.go:456-525`: SWAR hex.
  - `internal/infra/telemetry/metrics.go:84-107,297-365`: a lock-free histogram with a `Gosched` spin for one observation per sync.
  - `internal/infra/sqliteindex/store.go:54,208-239,281-298` and `tx.go:64-78,237-291`: argument and statement caches.
  - `internal/cli/cmd_serve.go:61-116`: `serveMarks` threaded through root and execute.
- Fix: use the plain form unless the gate shows a wall-time regression on a real store.

**31. [low, compactness] Dead results, single-use helpers, duplicates and one function that sets the lint ceiling**
- Location:
  - `internal/infra/gitrepo/manifest.go:95-165`: gocognit 36, the limit in `.golangci.yml`; a table of key to setter brings it to about 8.
  - Unused results: `packcompact.go:101-109`; `sync_fetch.go:122` with `fetch.go:42,45`.
  - `internal/app/chain/issue.go:94`: a constructor that is a struct literal.
  - Single-use helpers in the CLI: `cmd_repair.go:228`, `cmd_query_explain.go:70`, `cmd_stats.go:191,212`, the `to*Output` converters.
  - `internal/cli/cmd_doc.go:48-80` against `:138-167`: duplicated command constructors.
  - `objstore/durability.go:375-414` against `internal/platform/atomicfile.go:441-455`: duplicated flush helpers.
  - Six separate scans of `objects/pack`.
  - Durability encoded three ways (`objstore/durability.go:56-58`, `refupdate.go:61-67`).
  - `sync bool` shadows the package (`objstore/packwrite.go:208`).
  - A 41-method `Store` whose collection and manifest methods need no git handle.
  - Ports in three files and inline in `internal/app/maintenance`; `Clock` redeclared in `dr`, `doctor` and `repo`.
- Fix: as named per line; lower the lint limits afterwards.

**32. [low, performance] Start-up work every process pays**
- Location: `internal/app/migrate/service.go:58` and `internal/infra/sqliteindex/schema.go:309` (regexps compiled at init); `internal/buildinfo/buildinfo.go:70-77` (the build record is parsed even in a fully stamped binary); `internal/infra/gitrepo/maint/orphans.go:18` (a map built at init); `manifest.go:209-222` with `format_detect.go:145-159` (format sampled on every start without db.yaml).
- Fix: compile or scan on first use; call `toolchain()` only when a field is empty; cache or persist the detection.

**33. [low] Telemetry**
- Location: `internal/infra/telemetry/audit.go:163-187,250-258,294-304` (records of committed transactions sit in a buffer and are never fsynced: at-most-once, unstated); `audit.go:80-86` (`FlushInterval` accepted and ignored); `scrape.go:119-138,197-212,346-361` and `format.go:222-439` (byte-for-byte compatibility with client_golang's chunking, sort quirks and two prototext formats).
- Fix: flush on success and `Sync` on `Close`, or state the loss window. Drop the dead option. Keep text 0.0.4 and delimited protobuf only, if "parses identically" is enough.

**34. [low, tests] Gaps in the suite and in the performance gate**
- Suite:
  - No test for the cases of #1, #3 (above the adapter), #6, #8, #17, #20, or the pipelined stop of #21.
  - `pkg/ledgerdbsdk/watch_test.go:17,295` and `close_test.go:196`: 5 s bounds and fixed sleeps, where `internal/testutil` uses one minute.
  - SDK failure paths with no test: `index.go:229-230,334-338,451-452,582,584`; `client.go:212-218`.
  - Three fuzz targets in all (`internal/infra/packread/reader_test.go:726,740`, `internal/infra/txv3/differential_test.go:66`): none for restore archives, the db.yaml parser, cursors or pack indexes.
- Gate:
  - `tools/benchgate/gate.go:394-407`: `suspect` passes.
  - `tools/benchgate/main.go:157-161`: allocations may grow 10% per benchmark.
  - `scripts/bench-gate.sh:27-31,215-224`: benchmarks inside `internal/` compare each side's own copy.
  - `bench/sync_test.go:83-104`: the incremental sync races background compaction and is judged on its mean.
  - `.github/workflows/ci.yml:107`: `bench/scale` is outside vet and lint.
- Fix: one test per item. A tight threshold for `allocs/op`. Overlay the head's benchmark files or move gated benchmarks to `bench/`. Report p50. Add `-tags scale` to one vet and lint step.

### Decisions

Recorded when the round's recommendations are implemented.

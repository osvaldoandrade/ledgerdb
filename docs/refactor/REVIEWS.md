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

Recorded when the round's recommendations are implemented.

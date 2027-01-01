# Changelog

All notable changes to LedgerDB are recorded here. Releases are cut from tags
(`vX.Y.Z`); every entry that touches a surface listed in
[Storage Contract](https://github.com/osvaldoandrade/ledgerdb/wiki/Stability-Storage-Contract)
is called out under **Storage contract**.

## Unreleased

## v1.0.0 — 2027-01-01

v1.0.0 is the first release under the
[v1.0 Contract](https://github.com/osvaldoandrade/ledgerdb/wiki/Stability-V1): from here on
LedgerDB follows semantic versioning. The TxV3 wire format, the CLI command
surface with its exit codes and `--json` payloads, the exported Go SDK and
the `db.yaml` schema change incompatibly only in a new major version.

### Upgrading from v0.3.2

Replace the binary or update the npm package. The repository format is that
of v0.3.2 and existing sidecars keep their tables: repositories and sidecars
need nothing. Two things can appear on disk that older releases ignore: in
amend mode a small file `ledgerdb-built-on` in the git directory, and in a
sidecar a table named `collection_<name>_<8 hex>` for a new collection whose
name collides with another one ignoring case. A caller can notice these
changes, all listed under **Storage contract** below (an entry without a
pull request number is from #174 or #176):

- **Tokens.** `GITHUB_TOKEN` and `GH_TOKEN` are sent to GitHub hosts only:
  set `LEDGERDB_GIT_TOKEN` for any other HTTPS remote.
- **Exit codes.** Mistakes of the caller that exited 1 exit 2
  (`validation`): SQL that `query explain` cannot run, a `maintenance gc
  --prune` value that is not a date, a `truncate` threshold outside 1678 to
  2262, and an unknown `--durability` for `init`, `collection apply` and
  `migrate apply`, which was ignored. A command that panics exits 1, where
  it exited 2. An index sync that keeps losing to another sync exits 4
  (retryable). A command that meets a damaged stream exits 4, where it
  exited 1. `collection apply` with an invalid `--indexes` exits 2. `repl
  --script` exits with the code of the first line that failed, where it
  exited 0.
- **A write that was committed** while its sync or its last flush failed
  reports `retryable: false`, with `committed`, `commit` and `tx_id` in its
  details: a client that retries on that error must stop, or it writes
  twice.
- **A `push` or `sync` to an `origin` without a URL** fails, where a push
  could write into the repository of the current directory.
- **Under `full`**, `init`, `collection apply` and `migrate apply` take one
  device flush more (about 10 ms each on macOS), the price of not leaving a
  half-written `db.yaml`, `schema.json` or `indexes.json` after a crash.
- **`serve` and `repl`** apply the global flags of the process to every
  request and line; all but `--repo` were dropped.
- **The date of a commit** is the timestamp of its transaction.

### Security

- **Tokens go only where they belong** (#171). No token is sent over plain
  `http://`, except to a loopback address. `GITHUB_TOKEN` and `GH_TOKEN` go
  only to GitHub hosts (github.com and its subdomains, `*.ghe.com`, the host
  of `GITHUB_SERVER_URL` and `GH_HOST`); they were sent to any HTTPS remote.
  `LEDGERDB_GIT_TOKEN` still serves any HTTPS host.
- **An exported `GIT_DIR` no longer redirects LedgerDB's git commands**
  (#171). With `GIT_DIR` or one of its kin in the environment, bundle,
  restore, gc, truncate and signed commits acted on that other repository,
  or failed.
- **A push never lands in the current directory.** With an `origin` that has
  no URL in the git configuration, or an empty one, `push` wrote the
  database's `main` into the git repository of the current directory, if
  there was one, and exited 0; `sync` ended in an internal error. Both now
  fail with `origin has no URL (set remote.origin.url)`.
- **A push sends the token of the URL it goes to.** With an `origin` that
  has a `pushurl`, or several URLs, `push` chose the credentials by the first
  URL and sent them to the last: a `GITHUB_TOKEN` reached a host that is not
  GitHub's, or a token went over plain `http://`. The URL of the push now
  decides, so a `pushurl` at GitHub also gets its token.
- **`query explain` runs one statement, and cannot write.** A query with a
  second statement was answered with `explain takes one statement` after
  SQLite had run what followed the first: `SELECT 1; PRAGMA query_only = 0;
  DELETE FROM t` emptied the table, and an `ATTACH` created a file. Such a
  query is now refused before the sidecar is opened.
- **A restore refuses a sparse archive entry**: an archive of 2.5 kB could
  expand to 1 TiB of zeros.

### Fixed (data safety)

- **A pack compaction never deletes the pack it made.** After a compaction
  that a crash stopped just before its deletions (or whose deletions the
  system refused), a later one could rebuild the same merged pack, whose name
  is its content's, and delete it with the packs it replaced: the objects
  were lost. A large write right after such a stop was enough. Releases
  0.3.0 to 0.3.2 have the defect.
- **Two index syncs that overlap apply each commit once** (#171). The state
  a sync started from is a precondition of its SQLite transaction; the sync
  that loses starts again, and after four lost passes fails with `index
  state changed by another sync` (exit 4, retryable). An interrupted state
  sync no longer makes a later history sync apply a commit twice.
- **Collections whose names differ only in letter case have their own
  tables** (#170, #171). SQLite compares table names without case, so
  `Users` shared the table of `users` and each read the other's rows. A new
  collection whose table name would collide gets `collection_<name>_<8
  hex>`, recorded in `collection_registry`; every existing sidecar keeps its
  tables. The SDK's `GetIndexed` and `ReadDoc` read the table the registry
  names.
- **A collection named as git's own directory is refused** (#171, #173):
  `.git`, `.GIT`, `git~1` and their kin. A put into one succeeded, could
  never be read back and broke `integrity verify` and `stats` for the whole
  repository. Fetch and sync refuse an origin that holds one.
- **A document write whose sync failed is not retried into a duplicate**
  (#173). The CLI reported the failed sync as retryable although the write
  was committed, and a client that retried wrote twice. The error now says
  `retryable: false` and carries `committed`, `commit` and `tx_id` in its
  details; the SDK returns the write's result with the error.
- **Sync** (#171, #173): a torn `main` is refused instead of being replaced
  by origin's tip; in amend mode a document only origin changed is no longer
  a conflict, and `ours` no longer overwrites it; an `ours` resolution keeps
  the schema version; a collection named `DOC_*` is no longer taken for one
  stream; a signed replay keeps the original author and date; the backoff is
  capped at 6.4 s.
- **`sync --on-conflict ours` stops when it cannot read origin's version of
  a document.** It wrote its resolution anyway, without knowing what it
  replaced.
- **`clone` refuses an origin whose `main` holds a collection named as git's
  own directory**, with the error of a fetch, and leaves nothing at its
  path.
- **`sync` refuses a `--durability` that does not exist** (exit 2). A replay
  flushed as under `full` and the flag was ignored.
- **A restore never deletes what appeared at its target** (#173). It builds
  next to the target, verifies there and publishes with one rename: a failed
  restore leaves nothing at the target, and something that comes to be there
  meanwhile is refused. On Windows the publish uses a move that refuses an
  existing destination; a plain rename replaced a file there.
- **A backup is consistent with itself** (#173). It copies `db.yaml`,
  `collections/` and `migrations/` once, before the bundle, and archives
  those copies: `db.yaml` could name a migration the archive lacked.
- **`db.yaml`, `schema.json` and `indexes.json` are replaced, not rewritten
  in place**, and flushed as the durability level says (#171, #173): file
  and directory under `full`, written out under `ordered`, nothing under
  `relaxed`. A crash could leave one half written.
- **A flush that fails after `main` moved is reported** (#171): `update main
  ref: write committed, durability unknown: …`. It was dropped.
- **A stale ref lock is taken over by one writer at a time** (#171); a
  writer whose lock was taken over fails with a retryable error.
- **A truncate is bound to the commit its plan was computed on** (#173): it
  is refused when `main` moved since, and its plan commit is flushed before
  its branch.
- **Go SDK** (#171, #173): `Close` leaves no watch behind and waits for the
  compaction of its own repository only; several clients writing while one
  closes no longer panic; racing `OpenIndex` calls keep one handle;
  `QueryPaginated` pages a query that ends in a `--` comment, refuses a
  limit above `MaxInt32` instead of panicking, and takes memory for its
  rows, not for its limit; a client stays on the repository `New` resolved
  when the program changes directory; an index sync builds the declared
  indexes and counts violations as the CLI's does.
- **A write never replaces a transaction file.** Two writes of the same
  operation to one document within one nanosecond of the clock (a coarse
  clock, as on Windows, or one that stepped back) left one file and a chain
  that named a missing parent. A put, a patch, a delete and a revert now
  stamp one nanosecond after the head they read, and the store refuses any
  write that would still replace a file, a sync resolution among them, with
  the retryable `stream head changed` (exit 4).
- **A write that was committed while its last flush failed returns its
  result.** The CLI prints the result and exits 1 with `retryable: false`
  and `committed`, `commit` and `tx_id` in the details; the SDK returns the
  result with the error. The CLI printed nothing, and a client that retried
  wrote twice.
- **A writer that stalled while it held the ref lock no longer renames
  another writer's lock over `main`**: the ownership of the lock is checked
  at the rename, and the stalled writer fails with `ref lock was taken over
  as stale`.
- **What a stream's `HEAD` file holds never leads a read out of the
  stream.** A damaged `HEAD` that held a path was followed, also into
  another document: the read returned that document's transaction. A `HEAD`
  is now followed only when it holds `tx/<file name>`; otherwise the
  document reads as not found and `integrity verify` reports the stream's
  head as unreadable.
- **Sync**: a directory flush that fails before `main` moves fails the
  operation (`sync object directory: …`, `sync pack directory: …`) instead
  of being dropped; a sync refused for conflicts writes no object and names
  the conflicts ref of the earlier attempt instead of making one per
  attempt; in amend mode the base of a sync is the commit `main` was built
  on, where `--on-conflict ours` could publish a stale document after an
  earlier fetch or refused sync had moved the tracking ref; two processes
  that fetch into one repository take turns (not on Windows), where a pack
  index written by one and read half-made by the other broke every later
  fetch; a push through the system git is refused when origin moved
  elsewhere, as the built-in push already was.
- **A pack compaction verifies what it copies**: the index against its
  checksum, each entry against the end of its pack, each object against its
  id. A panic inside a compaction is reported as a warning instead of
  ending the process.
- **A backup holds what its `db.yaml` names**: each directory is read
  before the next is listed, `db.yaml` first, and a file that shrank or grew
  while it was archived fails the backup (`archive <name>: source shrank
  while being archived (n of m bytes)`).
- **`migrate apply` reads `db.yaml` again before each write.** It wrote back
  the copy it read at start, losing what another command had changed
  meanwhile; a migration another `migrate apply` recorded is skipped.
- **`truncate`**: a truncate that fails removes the safety branch it made;
  a threshold outside the years a nanosecond timestamp holds (1678 to 2262)
  is refused with exit 2, where `3000-01-01` was read as a date in 1830 and
  planned on.
- **A failed `init` can be run again**: it removes the `HEAD` it wrote.
- **`maintenance gc` and `maintenance run` keep the repository locked while
  their git runs, also when `ledgerdb` is killed** (not on Windows). The
  lock ended with the process, and a writer could run beside a `git gc`
  that was still pruning.
- **An index sync that loses a race while it patches a row is retried**, or
  ends with `index state changed by another sync`; it failed with a missing
  document.
- **Go SDK**: an index in history mode is rebuilt after the client's own
  sync replayed local commits. It failed for good with `last indexed commit
  not found in repo`.
- **Windows**: a reader of `db.yaml`, `schema.json` or `indexes.json` no
  longer fails the write that replaces the file.
- **Go SDK: a `RepoPath` with blanks around it opens the repository in its
  own format.** `db.yaml` was read through the path as given, was not
  found, and a repository without documents was opened as sharded and
  append whatever its `db.yaml` said, and written into.
- **`collection apply --indexes` refuses a JSON object** (`decode indexes:
  expected a JSON array, got an object`). It was cut at its commas and
  written as indexes that named nothing.
- **`maintenance run` fails when its sidecar step fails.** A step that
  reported itself skipped together with an error was recorded as skipped,
  and the error was dropped.
- **`index sync` and `index watch` report a sidecar that does not close**
  (exit 1; `index sync` prints no result then). They exited 0.
- **`schema scaffold --force` replaces its file as a whole**: a crash, or a
  reader at the wrong moment, found a file cut short.

### Fixed

- **The npm package can be published again** (#162). Since v0.3.1 the
  publish workflow authenticated through npm trusted publishing alone
  (#144). The package has no trusted publisher on npmjs.com, which only a
  maintainer with 2FA can set up, so v0.3.1 and v0.3.2 reached GitHub and
  not npm. `npm-publish.yml` now tries trusted publishing first and, when
  npm does not accept it, publishes with the `NPM_TOKEN` secret, as it did
  up to v0.3.0. Both sign npm provenance. The run says which one it used,
  prints what npm's log says about a failed OIDC exchange and gives the
  command that sets up the trusted publisher. npm is ending direct
  publishing with tokens that bypass 2FA (it targets 2027-02-28), so the
  token is the way in until the trusted publisher exists, not a second way
  to keep. 0.3.2 reached npm this way on 2026-12-25 and took `latest` from
  0.3.0. 0.3.1 followed the same day, under the `previous` dist-tag.
- A release published after a newer one no longer becomes npm's default
  install: it goes under the `previous` dist-tag instead of `latest`.
- **`query explain` reports SQL it cannot run as invalid input** (#164):
  exit 2 (`validation`) with `invalid SQL: …`, for a syntax error, a table
  or column that does not exist, and an empty query. It exited 1
  (`internal`). A query with a second statement is refused: only the first
  ran under `EXPLAIN QUERY PLAN`, and the rows of the second were read as
  the plan. A sidecar that is missing or is not a database is still an
  internal error.
- **`maintenance gc --prune` with a value git does not read as a date exits
  2** (#164), before gc waits for the repository lock. Only `git gc` read
  the value, after the wait, and its failure was an internal error.
- The error for a path that is not a repository says `open git repo:` once.
  Reads and writes said it twice (#164).

- **`integrity verify`** reports a stream filed under another document's
  name, or mixing two documents, with the new issue code `stream_mismatch`,
  and a panic of one of its workers ends the command with an error instead
  of killing the process (#171).
- **`doctor`** returns the error of a cancelled context instead of grading
  it as damage, and advises `repair manifest` only for an ambiguous format
  (#171).
- **`serve` and `repl` apply their global flags to every request and
  line** (#173). `--sign-key`, `--sync=false`, `--durability`, `--json` and
  the log flags given to the process were dropped, all but `--repo`: a
  `--durability <typo> serve` accepted writes, and `--json serve` answered a
  request without `--json` in text. A request or line that sets a flag
  itself still wins.
- **`doc put` and `doc patch` read `--file -` from standard input** (#173),
  which inside `serve` is the `"stdin"` of the request, as the advice of
  `serve` already said. It failed with `open -: no such file or directory`.
- **A dry run exchanges nothing with origin** (#173): `migrate apply
  --dry-run` and `maintenance snapshot --dry-run` fetched and synced.
- **`serve`** (#173): a request line is limited to 2 GiB and a longer one is
  answered with a validation error, where the process grew without bound;
  after a failed write-through of `--index-db`, requests that changed
  nothing repeat the failure until a backoff ends (1 s, doubling, at most 1
  minute) instead of running the failing sync again, and a write retries at
  once; library log records written during a request go to the standard
  error of `serve`, not into that response.
- **`index watch`** (#173): with `--audit-log -` results and audit records
  no longer interleave on standard output; the error of closing the audit
  log is printed; a failure of the metrics server is reported from the watch
  loop. A flush of the audit log that fails while the watch runs is printed
  (`audit log error: …`), once per distinct failure; only the error of
  closing it was. A collection name that is not valid UTF-8 no longer
  panics the metrics observer and ends the watch (#166).
- **A usage mistake is reported before anything is fetched**: the
  `--threshold` and `--max` of `maintenance snapshot`, and the collection
  name and schema file of `collection apply`, were checked only after the
  automatic sync with origin.
- **`schema scaffold`** no longer writes through a dangling symbolic link
  (#173).
- **A pack compaction that fails is reported**, once, as a warning on
  standard error (the default `slog` logger for the Go SDK), and the packs
  that failed are not merged again while they are unchanged (#173). It
  failed silently on every write.
- **`init`, `collection apply` and `migrate apply` refuse a `--durability`
  that does not exist** (#173), as a document write does. They ignored it.
- **The audit log keeps writing after a write that failed** (#166): it
  loses the batch that write held, not every later record.
- **`diff --limit` lists the same documents on every run**: those with the
  smallest ids of each kind. It listed an arbitrary subset.
- **A read that waits for another operation on the same repository, in one
  process, ends with its context** (Go SDK, `serve`). It waited without
  end.
- **Reads go on while `maintenance gc` or `maintenance run` runs git, and
  between two documents of an integrity scan**, in the same process (Go
  SDK, `serve`; not on Windows). They waited for the whole run.
- **A process that works on many repositories closes the ones it has not
  used for a minute**, once it holds more than 64. It kept every repository
  it had ever opened.
- **`clone`** reports the error of removing what a failed clone left
  (`… (remove failed clone: …)`).
- A git command that writes without end no longer fills the memory of the
  process: 1 MiB of each of its streams is kept.
- **`serve`**: told to stop with requests already sent, it answers the one
  in flight and no other (it answered more about half the time); a panic of
  its idle maintenance is logged and `serve` goes on, where the process
  died; the write-through of `--index-db` follows a mutating command
  however it ended, since a write can be committed and still exit 1; a
  request that names the standard output of the process (`/dev/stdout`,
  `/dev/fd/1`, `CONOUT$`) is refused like one that names its standard
  input, where its output landed between two responses.
- **A panic inside a command is reported as an internal error** (exit 1,
  as JSON with `--json`, the stack in a log line). The Go runtime printed
  its trace and exited 2, the code of a mistake of the caller.
- **`index watch`** ends at once on a second SIGINT or SIGTERM; it ignored
  every signal after the first while it wound down.
- **Go SDK**: a client made before its repository exists reads the
  repository's format the first time an operation finds one, and is held
  to its configured format as `New` holds it (it kept the defaults for
  life); a sidecar read that a concurrent `Close` overtakes returns
  `ErrIndexNotOpen`, not the driver's `sql: database is closed`; the pack
  files a process keeps open are closed a minute after its last client
  closed.

### Added

- **TypeScript SDK: log entries have `timestamp_ns`** (#165). A
  transaction's timestamp is in nanoseconds since the Unix epoch, more than
  a JavaScript number holds, so the `timestamp` of an entry is rounded to a
  multiple of 256 ns. `log()` and `logPage()` now also return
  `timestamp_ns`, the same value as a string with every digit the binary
  printed.
- `gh workflow run npm-publish.yml --ref main -f tag=vX.Y.Z` publishes a
  release with main's copy of the workflow, for a release whose own copy
  cannot publish. It refuses unless `npm/ledgerdb` on main is the one at the
  tag. The provenance of a package published this way names the workflow at
  main instead of the tag: for 0.3.2, `npm-publish.yml` at
  `refs/heads/main`, commit `7c336e0`. The binary the package downloads is
  the release's, whose own provenance names the tag.
- `scripts/npm-publish.sh` holds the publish logic, and CI tests it against
  a fake npm (`scripts/npm-publish.test.js`).

### Changed

- **The CLI starts faster and uses less memory** (#166). The binary links
  no Prometheus package: `version` and `doc get` take about 0.45 ms less and
  a process peaks 1 MiB lower. `/metrics` answers byte for byte as before.
- **`init`, `collection apply` and `migrate apply` cost one device flush
  under `full`** (#173), the price of the durability fix above: on macOS
  `init` +9.9 ms, a `collection apply` that changes its files +8.3 ms,
  `migrate apply` of two migrations +33.7 ms; +1.2 to +5.2 ms under
  `ordered`; nothing under `relaxed` or for an apply that changes nothing.
  `truncate --yes` costs about 7 ms more.
- **Reads and writes do less work** (#173): Go SDK document reads on a
  quiet repository are 18% to 60% faster, document writes allocate 10% to
  20% less, and a state sync of 4,000 documents in batches takes 22 ms
  instead of 64 ms.
- **A sync replay flushes what a document write flushes at the same
  durability level** (#173). It flushed every object and the ref to the
  device at every level. Under `full` the guarantee is the same with fewer
  flushes; under `ordered` and `relaxed` a replay is now as durable as any
  other write there. A sync that replays 10 commits takes 168 ms instead of
  1,317 ms.
- A write that finds `main` locked waits for the lock to go instead of
  sleeping a random time: same attempts, same total wait (#173).
- **Reading a document decodes the one entry it needs of each directory**,
  not every entry: in a flat collection a Go SDK read takes 161 µs instead
  of 322 µs and allocates 19 KiB instead of 306 KiB; in a sharded one,
  21 µs instead of 76 µs; a `doc get` through `serve`, 301 µs instead of
  405 µs.
- **A write repeats less work**: under `relaxed` a put allocates 191 KiB
  instead of 556 KiB, and the put that merges packs 0.6 MiB instead of
  6.9 MiB, in 5.5 ms instead of 6.6 ms.
- **A sync that replays many commits into one directory** searches its
  trees through an index: the lookups of a replay of 20,000 documents take
  11 ms where they took 849 ms.
- **The date of a commit is the timestamp of its transaction.** It was the
  wall clock at the moment of the commit.
- No regular expression is compiled when the CLI starts: about 150
  allocations less per process.
- `migrate apply` reads `db.yaml` once more per migration it records, 15 to
  20 µs each.
- **`serve --index-db` keeps its sidecar open** instead of opening and
  closing it around every write: a put with its write-through takes 2.4 ms
  instead of 3.6 ms. The sidecar is closed when a sync fails and when
  `serve` ends, and opened again when its file is removed or replaced.
  Until the next checkpoint a power loss can cost the sidecar more of its
  last transactions than before; it stays consistent, and the next sync
  brings it to `main`, as for `index watch`. On Windows the file cannot be
  removed while `serve` holds it.
- **A put no longer fails when the clock has not passed the last write of
  its document**: it is stamped one nanosecond later, as the other writes
  are.

### Storage contract

- Two more mistakes of the caller exit 2 with kind `validation` instead of 1
  (`internal`): SQL that `query explain` cannot run, whose message now
  starts with `invalid SQL: `, and a `maintenance gc --prune` value that is
  not a date (#164).
- New sidecar tables may be named `collection_<name>_<8 hex>` (#170): only
  for a new collection whose plain table name would collide, ignoring case,
  with an existing table or registry entry. `collection_registry` gives the
  table of every collection; existing sidecars are unchanged.
- `integrity verify` has a new issue code, `stream_mismatch` (#171).
- The error of a document write whose sync failed after the commit has
  `retryable: false` and `details` with `committed`, `commit` and `tx_id`
  (#173). Exit code, kind and message are unchanged.
- Exit codes that changed (#171, #173): an index sync that keeps losing to
  another sync exits 4 (`conflict`, retryable); `integrity verify --since`
  with a base that exists and cannot be read exits 1 with the cause, where
  it exited 2 and said the base was missing; a restore whose archive is
  invalid and whose target cannot be written exits 1, where it exited 2;
  `init`, `collection apply` and `migrate apply` with an unknown
  `--durability` exit 2, where they succeeded.
- **A damaged stream exits 4** (`conflict`, not retryable), as the CLI
  reference says of an inconsistent repository, in every command that meets
  one: a stored transaction that does not decode or is not valid, a broken
  chain, a chain that cannot be replayed. It exited 1, or 2 where an
  `index sync` met an invalid transaction. `inspect blob` of a blob that is
  not a transaction still exits 1.
- **`repl --script` exits with the code of the first line that failed**; it
  exited 0. The lines after a failure still run, and `doctor` with a warning
  counts as a failure. The interactive REPL still exits 0.
- **An `--indexes` that is not valid exits 2** (`validation`), where it
  exited 1, and is reported before anything is fetched.
- Three error messages of `restore` name its staging directory, next to the
  target, where they named the target (#173).
- `GITHUB_TOKEN` and `GH_TOKEN` authenticate GitHub hosts only (#171); set
  `LEDGERDB_GIT_TOKEN` for any other HTTPS remote.
- In amend mode a repository can hold a new file in its git directory,
  `ledgerdb-built-on` (41 bytes): the commit `main` was built on, written
  when a fetch cannot fast-forward or a sync fails, removed when `main`
  moves. Older releases ignore it.
- The committer date of a commit equals its transaction's timestamp.
- A write committed with unknown durability exits 1 with kind `internal`,
  `retryable: false` and `details` holding `committed`, `commit` and
  `tx_id`, and prints its result. Where the same error also matched a
  retryable failure it exited 4.
- `query explain` with anything after its first statement exits 2 with
  `explain takes one statement`, also where the second statement was a
  syntax error (SQLite's message, exit 2) or a write (`attempt to write a
  readonly database`, exit 1).
- A `truncate` threshold outside 1678 to 2262 exits 2.
- A backup archive with a sparse entry is refused: `invalid backup archive:
  entry … is not a regular file (type sparse)`.
- New error texts for failures that had none or were dropped: `sync object
  directory: …`, `sync pack directory: …`, `archive <name>: source shrank
  while being archived (…)` and `… source grew while being archived`,
  `stream tx missing: HEAD of <dir> names "<content>", which is no file of
  its tx directory`, `compaction panicked: …`, and the pack errors now say
  what failed (`list packs: `, `lock compaction: `, `read pack <name>: `,
  `pack object <id>: `, `write pack file: `).
- A sync that is refused again names the conflicts ref of the earlier
  attempt.
- A command that panics exits 1 (`internal`), where the runtime exited 2.
- A `serve` response to a mutating command that exited non-zero carries
  `index_sync` when `--index-db` is set.
- New error texts: `decode indexes: expected a JSON array, got an object`
  (exit 1, as the other errors of `--indexes`); `invalid request: <name>
  would write to the serve protocol stream; name a file` (exit 2).
- `schema scaffold --force` needs a writable directory (it renames a new
  file into place), and another hard link to the old file keeps the old
  content.

## v0.3.2 — 2026-12-25

### Upgrading from v0.3.1

Replace the binary or update the npm package. The repository format and the
sidecar schema are those of v0.3.1: repositories and sidecars need nothing.
A caller of the CLI can notice three changes, listed under **Storage
contract** below:

- Invalid input exits 2 with kind `validation`, as the
  [CLI reference](https://github.com/osvaldoandrade/ledgerdb/wiki/SDK-CLI-Reference)
  documents: a payload or patch that is not JSON, a JSON Patch that does
  not apply, and usage mistakes (an unknown command, subcommand, flag or
  flag value, a stray argument, a missing flag or input). They exited 1
  (`internal`), except an unknown subcommand, which printed help, and a
  stray argument, which was ignored, both with exit 0. Code that checks for
  exit 1 or kind `internal` in these cases must check for 2 or
  `validation`.
- `ledgerdb doctor` exits 1 (warn) for an amend repository with a remote,
  which cannot sync updates.
- The TypeScript SDK's `log()` returns a document's whole history instead of
  its newest 100 transactions. `logPage()` returns one page.

### Added

- **The CLI reference is generated from the commands themselves.**
  `go run ./internal/tools/clidoc -version vX.Y.Z` renders the wiki page
  [SDK CLI Reference](https://github.com/osvaldoandrade/ledgerdb/wiki/SDK-CLI-Reference)
  from the command tree: every command, flag, default, required flag and
  environment variable, plus exit codes and the error JSON. The release
  workflow renders it from the tagged source and publishes it to the wiki for
  every final release, so the page always matches the latest release. Tests
  fail when a command or flag has no description, or when the code reads a
  `LEDGERDB_*` variable that the page does not document.
- `--help` of 22 commands that had only a one-line summary now explains what
  they do (`init`, `clone`, `status`, `push`, `collection apply`, every `doc`
  command, `index sync`, `inspect blob`, `maintenance snapshot`, `stats`,
  `diff`, `migrate`, `query explain`, `repl`, `schema scaffold`, `version`).

### Changed

- The `wiki/` folder is gone again: as decided in #128, the GitHub wiki is
  the only source of the documentation, and the pages the folder held were
  identical to the published ones.

- **The TypeScript SDK builds with TypeScript 7.** Its `tsconfig.json` sets
  `rootDir` and `types`, which TypeScript 6 stopped inferring. The JavaScript
  and type declarations it emits are byte for byte those TypeScript 5.9 built.
  `package-lock.json` pins its dev dependencies, and a new `TypeScript SDK`
  CI job builds it, so a compiler update can no longer break it unnoticed.
- **go-json-experiment/json v1.27.2**, which now mirrors Go 1.27's
  `encoding/json/v2`. It produces the canonical bytes documents are hashed
  with, and those are unchanged, so the storage contract is too. On 200,066
  inputs, every output and every rejection was identical between the two
  versions. The inputs were edge cases, the repository's JSON files and
  200,000 generated documents. One-shot CLI processes keep their time and
  peak memory, measured on macOS and Linux.
- New tests pin the canonical bytes (`internal/infra/canonicaljson`): edge
  cases for each rule, and a digest over 20,000 generated documents. A
  library update or a refactoring that changes a single byte fails CI.
- New tests pin the bytes and hash of a TxV3 transaction of every op, which
  every document's hash chain depends on, and the 375 ms bound of the wait
  between write attempts that the documentation states (#154).

### Deprecated

- `ledgerdb_cas_retries_observed_total` is always 0: `index watch` writes
  nothing, so it has no CAS retries to observe (#151). Its help text says
  so and names v0.5.0 (#159), the first release the deprecation policy lets
  remove it: deprecated in 0.3, kept through 0.4. A writer whose attempts
  run out still exits 4 with `"retryable": true`.

### Fixed

- **Invalid input exits 2 (`validation`), as the CLI reference documents**
  (#149). These exited 1 (`internal`):
  - a payload or patch that is not JSON, now reported as `invalid JSON: …`;
  - a JSON Patch that is malformed or does not apply, as `invalid patch: …`;
  - usage mistakes: an unknown command or flag, a flag value that does not
    parse, a flag without its value, the wrong number of arguments, a missing
    required flag.

  With `--json`, an error raised before the flags were parsed (an unknown
  command) now comes out as JSON. `migrate status` no longer declares its
  own `--json`, which hid the global one and printed its errors as text. The
  Go SDK exports `ErrInvalidJSON`, `ErrInvalidPatch` and `ErrHeadChanged`.
- **Replayed commits keep their signatures** (#150). When origin had moved,
  a `ledgerdb sync` without `--sign`, or the auto-sync of an unsigned write,
  replayed commits written with `--sign` as unsigned commits. A commit whose
  original was signed is now signed again, with `--sign-key` when given and
  otherwise git's default signing key.
- **Slow index syncs are visible** (#151).
  `ledgerdb_index_sync_duration_seconds` used Prometheus' default buckets,
  which stop at 10 s, so a slower sync only reached `+Inf`. The buckets now
  continue to 600 s; the default ones stay. The Grafana dashboard in
  `dashboards/grafana` queried two metrics that do not exist. Its panels now
  show sync duration and unique-index violations, and name the alerts of the
  wiki's Alerts page. Its links went to `docs/` pages that never existed and
  now open the wiki's Performance Overview and Alerts pages (#160). A test
  fails when a panel queries a series `index watch` does not export, or a
  link names a file the repository does not have.
- **The TypeScript SDK installs** (#152). Its postinstall downloads the CLI
  release of the SDK's own version, and the SDK was at 0.1.0, a release that
  does not exist, so `npm install` failed. The SDK is now 0.3.1. A test fails
  when it falls behind the newest release in this file, so the pull request
  that cuts a release must bump it. A relative `repoPath` or `dbPath` now
  works, resolved against the process's working directory. `log()` returned
  at most 100 transactions; it now returns the whole history, and the new
  `logPage()` returns one page.
- **Amend mode with a remote explains itself** (#153). Amend commits have
  no parent, so with a remote every update of a document the remote already
  has stops the sync, and so does every later write until the conflict is
  resolved. `ledgerdb doctor` now warns about that setup instead of advising
  `ledgerdb sync`, and the conflict message names the cause and points to
  append mode.
- **The Go SDK can restart a watch as soon as it ends** (#155). A watch
  whose context was canceled closed its channels before it counted as
  finished, so `StartIndexWatch` right after could fail with
  `ErrWatchRunning`.
- **The git fallback covers SSH remotes and `clone`, and never prompts**
  (#156).
  - **Scope:** when the in-process client cannot authenticate, or agree on
    SSH algorithms, a fetch, push or clone runs once more with the `git`
    command, so credential helpers and the SSH configuration, agent and
    known hosts apply.
  - **What was broken:** SSH failures never triggered that fallback, `clone`
    had none, and OpenSSH could still prompt on the terminal.
  - **Now:** SSH prompts are disabled along with git's own. A repository
    the fallback clones has the layout of one the in-process client clones.
- **Pack files and indexes left without their counterpart are deleted**
  (#157). On Windows, a file another process has open cannot be deleted:
  - compaction then deleted the index of a pack whose pack file stayed;
  - or it left the index of a pack whose pack file went.

  Nothing ever removed either. Compaction now keeps a pack whole when it
  cannot delete its pack file, and merges it again later. `maintenance run`
  deletes such leftovers once they are an hour old.
- **Every usage mistake exits 2 (`validation`)** (#159), as the CLI
  reference documents, and before the command runs. These did not:
  - a mistyped subcommand: `ledgerdb doc gte` printed the help of `doc` and
    exited 0, as if it had run. It now gets the suggestions an unknown
    command gets;
  - an argument a command does not take. Fourteen commands ignored it, so
    `ledgerdb init ./data` initialized the directory of `--repo`, the
    current one by default, instead of `./data`: `init`, `status`, `push`,
    `stats`, `restore`, `truncate`, `repl`, `index sync`, `index watch`,
    `integrity verify`, `maintenance gc`, `maintenance snapshot`,
    `migrate apply` and `migrate status`;
  - `doc put` and `doc patch` given neither their JSON (`--payload`,
    `--ops`) nor `--file`, or both, which exited 1 (`internal`);
  - a value that `--log-level`, `--log-format`, `init --layout`,
    `init --history-mode` or the `--mode` of `index sync` and `index watch`
    does not know, which exited 1 (`internal`).

  An empty argument is still accepted, by every command that takes none: a
  shell passes one for an empty array, as `"${flags[@]:-}"` does in bash 3.2
  under `set -u`.

### Storage contract

- For the inputs listed under **Fixed** (#149), the exit code changes from 1
  to 2, the code the contract documents, and the error `kind` from
  `internal` to `validation`. Messages for a payload or patch the caller got
  wrong start with `invalid JSON: ` or `invalid patch: `, followed by the
  previous message.
- `maintenance run --json` has a new field, `orphan_packs_removed` (#157).
- `doctor`'s `remote` check warns for an amend repository with a remote
  (#153).
- Usage mistakes that exited 0 or 1 exit 2 with kind `validation` (#159):
  a command group given a subcommand that does not exist (it printed its
  help), a command given an argument it does not take (it ran without it),
  `doc put` and `doc patch` without their JSON or with it twice, and a value
  `--log-level`, `--log-format`, `init --layout`, `init --history-mode` or
  `index --mode` does not know. An empty argument is still accepted.

## v0.3.1 — 2026-12-24

### Upgrading from v0.3.0

Replace the binary or update the npm package. Nothing in the
[Storage Contract](https://github.com/osvaldoandrade/ledgerdb/wiki/Stability-Storage-Contract)
changes: the repository format, the sidecar schema and the CLI's JSON output
are those of v0.3.0. This is the first release whose files can be verified
(README, "Verifying a release").

### Added

- **Performance gate on every pull request** (`.github/workflows/bench.yml`,
  job `performance gate`). `scripts/bench-gate.sh` builds the base and the head
  of a pull request, runs the benchmarks listed in `bench/gate.conf` on both in
  interleaved rounds on one runner. `tools/benchgate`, using benchstat's
  statistics (medians and Mann-Whitney U tests), fails the job when the head
  is confidently worse than the base grown by 10% in time, or by 10% in
  allocations or another per-op counter, or when the geometric mean of the
  time per operation grows by more than 5%. Write benchmarks are judged on
  their median latency (`p50-ms`), which disk stalls on shared runners do not
  move. A slowdown accepted
  on purpose needs the `perf-regression-accepted` label. A nightly `drift` job
  runs the same comparison between `main` and the latest release. Run it
  locally with `scripts/bench-gate.sh origin/main`.
- Benchmarks for one-shot CLI processes (`doc get`, `doc put`, with their
  peak memory), the resident `serve` mode, 256 KiB documents, the default
  durable write path, a full and an incremental index sync, and object lookups
  in one pack and in 32 packs.
- **Weekly vulnerability scan** (`.github/workflows/vulnerabilities.yml`).
  Every Monday it does three checks:
  - govulncheck over `main`;
  - govulncheck over the six binaries of the latest release, the ones users
    run;
  - that the `toolchain` line of `go.mod` names the newest patch of a Go
    release the Go team still supports.

  A failing scheduled run opens an issue, and the next passing one closes it.
- **Dependabot** for the Go modules (weekly), the workflows' actions and the
  TypeScript SDK's dev dependencies (monthly). Minor and patch updates are
  grouped into one pull request per ecosystem, and each update waits 7 days
  after its release.
- A `minimum Go` CI job builds and tests with Go 1.26, the oldest release that
  LedgerDB and its Go SDK support. It fails when a dependency update raises
  the `go` line of `go.mod`. The lint job checks that every module is tidy.
- **Verifiable releases.** Every release file has signed SLSA build
  provenance, created with `actions/attest` and recorded in Sigstore's public
  transparency log. It states that `release.yml` built the file from the
  release tag.
  - `gh attestation verify` checks a download, and so does
    `cosign verify-blob-attestation` with the release's
    `provenance.sigstore.json`.
  - Each binary has a CycloneDX 1.6 SBOM, `ledgerdb-<os>-<arch>.cdx.json`. It
    lists the Go version, the modules linked into that binary and their
    detected licenses.
  - README, "Verifying a release", has the commands (#84, #86).
- A `release build` CI job runs `scripts/release-build.sh`, the release's own
  build, on every pull request. It builds the binaries and checks their SBOMs.

### Changed

- **One-shot CLI processes start about 0.9 ms faster and use about 1 MiB less
  memory.**
  - The JSON Schema library compiled the metaschemas of five drafts in `init`,
    which cost 1.2 ms and 1 MB at the start of every process, even a
    `doc get`. LedgerDB now carries a copy of it
    (`internal/thirdparty/jsonschema`, v5.3.1, Apache-2.0) that compiles them
    on the first schema compile.
  - Validation is unchanged: the copy passes upstream's full test suite.
  - Measured on an M1 Max with 400 interleaved runs, `doc get` went from
    8.54 to 7.65 ms (−10%) and its peak memory from 18.9 to 18.0 MiB.
- **Release binaries are built with Go 1.27** (toolchain go1.27.5). Building
  the module or the Go SDK still needs only Go 1.26.
  - On identical code, the performance gate's benchmarks are 3.4% faster in
    geometric mean.
  - Writes are 3–9% faster, and puts of 256 KiB documents are 17% faster.
  - Alone, Go 1.27 would make process start 0.35 ms slower. The change above
    more than makes up for that.
- The performance gate builds each side with the Go named by the `toolchain`
  line of its own `go.mod`, as its release binaries would be. A Go upgrade is
  therefore measured like any other change. `--local-toolchain` builds both
  sides with the local Go instead.
- Third-party actions in the workflows are pinned to a commit SHA, and
  Dependabot updates the pin.
- Dependency updates: go-git 5.19.5, prometheus/client_golang 1.25.0,
  protobuf 1.36.12, pflag 1.1.0 and ulid 2.1.2. In the performance gate the
  time per operation fell 2.4% in geometric mean, and one-shot `doc get` and
  `doc put` processes peak at 5–6% less memory.
- **The npm package is published without a token.** `npm-publish.yml`
  authenticates through npm trusted publishing (OIDC), and npm adds
  provenance to each version. It runs on its own, on the release tag. To retry
  a publish, run `gh workflow run npm-publish.yml --ref vX.Y.Z`; the old
  `-f tag=vX.Y.Z` form no longer exists. The `NPM_TOKEN` secret is no longer
  read.
- **Releases always run on their tag.** A manual run of `release.yml` on
  `main` pushes the next patch tag and starts the release on that tag. The
  release itself has three jobs:
  - `build` tests and builds without write access;
  - `release` signs the provenance and creates the GitHub release with `gh`,
    no longer through a third-party action;
  - `npm` starts the npm publish and waits for it.

### Fixed

- **The nightly scale job now fails when a budget is exceeded.** Its output
  was piped into `tee` without `pipefail`, so the job passed while the log
  reported `cold_cli_doc_get max RSS 54.6 MiB exceeds budget 48.0 MiB` (a
  budget calibrated on macOS, where the same process uses 19 MiB). Every
  latency metric now has a budget, p95 for reads and index syncs and the
  median for writes (`LEDGERDB_SCALE_BUDGET_<METRIC>_P50_MS`, new), since a
  single write stalled behind a shared runner's disk is the p95 of ten
  samples. The memory budgets match Linux.
- The read benchmarks seeded their 1,000-document corpus again on every
  `b.N` round (pull request benchmark runs took up to 29 minutes); fixtures
  are now built once per process. The nightly baseline comparison never ran:
  it downloaded an artifact that no job uploaded.
- **A read or a write could fail with "object not found" while pack
  compaction ran in another process.**
  - A lookup that missed listed the pack directory again only once.
  - Compaction publishes the merged pack before it deletes the packs it
    replaced, so the object never left the repository. A lookup that raced two
    compactions could still find the pack it had just listed deleted before
    opening it, twice in a row.
  - Lookups now list the packs again for as long as the set of packs keeps
    changing, at most 8 times. When nothing changes, a miss costs what it did.
  - CI caught it as an intermittent failure of
    `TestCompactionRunsAlongsideWriters`, where one of four concurrent writers
    failed with `read main commit: object not found`.
- **A read or a write could also fail with "packfile not found" while
  another process compacted packs, as seen on Windows.** LedgerDB reads packs
  with its own reader and hands what that reader cannot answer to go-git;
  `sync` and `push` read through go-git. Two cases broke go-git's lookups:
  - A pack file without its index. Windows refuses to delete a file that
    another process has open, so a compaction could delete a merged pack's
    index but not its pack file. git and LedgerDB's reader ignore such a
    pack. go-git loaded the index of every pack file it listed, so every
    packed read failed. It now ignores a pack file without its index, as git
    does.
  - Two compactions during one lookup. go-git reloaded the pack indexes and
    tried again only once. It now tries again for as long as the set of
    packs keeps changing, at most 8 times, as LedgerDB's reader does.
  - CI caught it as an intermittent failure of the same test on Windows,
    where a writer failed with `read main commit: packfile not found`.
- `go.mod` and `go.sum` were not tidy. They carried an unused
  `golang.org/x/exp` requirement and stale checksums.
- `SECURITY.md` named 0.2.x as the supported line. Security fixes go to the
  latest release.

## v0.3.0 — 2026-12-21

### Upgrading from v0.2.x

- Consumers that fingerprint an empty sidecar, by hash or by its 20,480-byte
  size, must update the fingerprint (see **Storage contract**).
- Ref compare-and-swap contention and "repository is busy" now exit 4
  (`conflict`, `retryable: true`) instead of 1.
- Building the module or the Go SDK requires Go ≥ 1.26; release binaries are
  unaffected.
- Collection names must be a single portable path component (see **Storage
  contract**).

### Security

- **Go 1.26 (toolchain go1.26.12) and patched dependencies** (go-git v5.19.2,
  go-billy v5.9.2, golang.org/x/net v0.65.0, golang.org/x/crypto v0.62.0,
  circl v1.6.5). `govulncheck` reported 68 reachable vulnerabilities on Go 1.25
  (end of life) and the old modules — among them `net/http`, `crypto/tls` and
  `crypto/x509` — and reports none now. Building the module or the Go SDK now
  requires Go ≥ 1.26 (`GOTOOLCHAIN=auto` downloads it); binaries are
  unaffected.
- The npm and TypeScript SDK installers no longer forward credentials when a
  download redirects to another host, refuse HTTP downgrades, and the
  TypeScript installer verifies SHA-256 checksums.

### Fixed (data safety)

- **`status` reports the ledger head on repositories created by older
  releases** (their `HEAD` points at a `refs/heads/master` that never exists).
- **Synchronization no longer discards unpublished local commits.** `Fetch`
  used the refspec `+refs/heads/*:refs/heads/*`, force-overwriting local
  `main` before every auto-synced write and on every `index watch --fetch`
  cycle: offline writes, rejected pushes and writes racing another process
  were silently dropped (a racing writer could even be told the write
  succeeded). Fetch now updates only `refs/remotes/origin/main` and
  fast-forwards `main` with compare-and-swap when that is safe.
- **Concurrent first writes are no longer lost.** The first commit on an
  empty repository had no compare-and-swap: in a reproduction, 7 of 8
  concurrent writers were acknowledged and their commits lost. The ref is now
  moved with git's lockfile protocol (`main.lock`, compare, write, fsync,
  rename), which also interoperates with git processes and cannot leave an
  empty or torn ref after a crash. Every move is recorded in the reflog.
- **`maintenance gc` can no longer corrupt the repository.** It defaulted to
  `--prune=now` and ran without coordinating with writers, deleting objects of
  in-flight writes (`git fsck`: invalid sha1 pointer). gc now runs under an
  exclusive repository lock that writers share, and defaults to git's 2-week
  prune expiry.
- **Amend mode no longer loses concurrent updates.** Writes declare the stream
  head they read (`ExpectedStreamHead`) and fail with a conflict when it moved.
- **An empty `refs/heads/main` no longer silently starts a new history.**
- **Index sync no longer loads the whole state into memory.** State-mode syncs
  stream changes in bounded batches (2,000 docs / 32 MiB per SQLite
  transaction); a one-year workload previously peaked at ~1.7 GiB RSS.
- **A document written again after a delete is readable through the history
  fallback** (it returned "document deleted").
- **`truncate --before <unix seconds>` is no longer read as nanoseconds**
  (it pointed to 1970); integers are interpreted by magnitude (s, ms, µs, ns).
- **Backups no longer report success while corrupt.** Archives are streamed,
  every close/sync error is checked, and the file is written to a temporary
  path and renamed, so a failed backup never replaces a good one. Archives now
  include `collections/` and `migrations/`, and the sidecar is copied with
  `VACUUM INTO` (a live WAL sidecar was previously copied without its
  committed rows). Archive format v2 lists every file with its SHA-256;
  `restore` reads v1 and v2 and verifies every hash before writing.
- **Missing `db.yaml` no longer switches a repository to the flat layout.**
  The format is detected from the tree; clones write the detected `db.yaml`.
  `ledgerdb clone` of a repository created by `ledgerdb init` works again
  (it targeted `refs/heads/master`).
- **Numbers keep their exact text.** JSON canonicalization no longer rewrites
  integers above 2^53 or long decimals through float64.
- **Document paths use `/` on every platform.** Stream and state paths were
  joined with the OS separator, so on Windows they held `\` and were
  converted only where git trees are read and written.

### Added

- CI on every pull request (`.github/workflows/ci.yml`): golangci-lint v2 over
  the whole module, race-enabled tests and offline shell suites on Linux and
  macOS, tests on Windows, govulncheck, installer tests. Contract tests
  (`internal/cli/contract_test.go`) freeze the CLI JSON shapes, exit codes,
  tree layout and sidecar schema that consumers rely on; additive changes are
  recorded with `-update`, breaking ones fail.
- `ledgerdb version [--json]` (version, commit, build date stamped at build
  time by the release workflow, the Makefile and `install.sh`).
- **`ledgerdb sync [--on-conflict fail|theirs|ours]`** and Go SDK
  `Client.Sync`: fetch, replay local-only commits on top of the remote (tx
  blobs reused byte for byte, chains stay valid), push, with bounded retries.
  Same-document conflicts preserve the local commits under
  `refs/ledgerdb/conflicts/<timestamp>` and report the documents.
- **`collection apply --enforce-schema[=false]`**: opt-in, per-collection
  validation of puts, patches and reverts against the collection JSON schema
  (numbers validated without float rounding); accepted transactions record
  `schema_version` (`sha256:<16 hex>`). Re-applying a schema without the flag
  keeps the current policy. Go SDK: `ErrSchemaViolation`.
- Error JSON gains `retryable` and, for sync conflicts, `details`
  (`docs`, `conflicts_ref`, `local_head`, `remote_head`).
- `--durability full|ordered|relaxed` (env `LEDGERDB_DURABILITY`, Go SDK
  `Config.Durability`). All levels move the ref with git's lockfile protocol.
  The CLI and `serve` default to `full`; the Go SDK defaults to `ordered`
  (`ledgerdbsdk.DefaultDurability`), set `Config.Durability` to
  `DurabilityFull` where every acknowledged write must survive a power loss.
  `full` orders a write's pack and new ref value with one write
  barrier before the ref moves and flushes the device once (F_FULLFSYNC on
  macOS) before acknowledging, so an acknowledged write survives a power
  loss. `ordered` keeps the barrier and skips the device flush: a crash never
  corrupts the repository, the last writes before a power loss may be lost
  (SQLite's default guarantee on macOS). `relaxed` keeps the atomic ref update
  only (bulk imports).
- `maintenance run --json`, the Go SDK maintenance stats and the maintenance
  record report `pending_objects`: loose objects plus the objects outside the
  largest pack, i.e. what maintenance would consolidate.
- `index sync|watch --batch-docs`, `--auto-rebuild`;
  `index watch --exit-after-errors`. Metrics
  `ledgerdb_index_last_success_timestamp_seconds` and
  `ledgerdb_index_unique_violations`.
- **`ledgerdb serve --stdio`**: a resident process speaking JSON Lines
  (`{id, args, stdin?}` → `{id, exit_code, stdout, stderr}`) that runs CLI
  commands in-process with the repository handle and pack indexes kept warm.
  `--index-db` keeps the SQLite sidecar at `main` after every write
  (write-through), and idle auto-maintenance packs loose objects. On the
  one-year scale workload a `doc get` through `serve` takes 0.3 ms (p50),
  against about 10 ms for a one-shot CLI call.
- **`ledgerdb maintenance run`** (`--full`, `--fsck`, `--db`): pack-refs,
  reflog expiry, geometric repack, safe prune (2 weeks), optional fsck and
  SQLite checkpoint/optimize, under the exclusive repository lock; records
  `ledgerdb-maintenance.json`.
- **`ledgerdb doctor`**: health report (main ref, manifest, loose objects,
  packs, stale locks, `gc.auto`, remote divergence, sidecar lag, last
  maintenance) with exit codes 0/1/2.
- Go SDK: `Client.Maintain`, `Client.Doctor`. TypeScript SDK: resident mode
  over `serve --stdio` by default (falls back to one process per call on older
  binaries), plus `maintain()`, `doctor()`, `close()` and
  `LedgerDBCommandError` with `exitCode`/`kind`.
- `integrity verify --incremental` (only streams changed since
  `refs/ledgerdb/verified`), `--since <commit>`, `--workers`, and
  `--fail-on-issues` (exit 4 when issues are found; the default still exits 0).
  `--deep` now also checks that `state/` matches the rebuilt document
  (`state_mismatch`).
- `ledgerdb backup verify <file>`: validates hashes, restores into a temporary
  directory and runs a deep integrity verify.
- `ledgerdb repair manifest [--layout] [--history-mode] [--force]`.
- `ledgerdb --version`.
- Scale harness (`bench/scale`, build tag `scale`) reproducing the measured
  team workload; nightly `scale` job in `bench.yml`.

### Changed

- Packed objects are read by LedgerDB's own pack reader
  (`internal/infra/packread`), which binary searches the pack indexes on disk
  and inflates only the requested object and its delta bases. go-git decoded
  every pack index and built a reverse map of every packed object on the first
  packed read (or existence check) of each process, so every one-shot call,
  reads and writes alike, paid time and memory proportional to the age of the
  repository. Loose objects, alternates and anything the reader does not
  handle still go through go-git. Reads look in packs before loose objects,
  as git does, and follow packs that a repack or a compaction replaces while
  they read.
- Writes store the objects they create in one pack per write
  (`objects/pack/pack-<sha1>.{pack,idx}`) instead of about 17 loose files.
  Small packs are merged by compaction: geometric (factor 2, the policy of
  `git repack --geometric=2`), by copying compressed entries without
  recompressing them (each checked against its CRC32), without an exclusive
  lock, inline in one-shot CLI calls and on a background goroutine in the Go
  SDK and `serve`. Packs of 256 MiB and more are left to maintenance, which
  still delta-compresses history.
- Full durability costs 4 writeouts, one barrier and one device flush per
  write, instead of a writeout per object and per object directory (about
  35), one barrier and two device flushes for the ref: the ref lock is taken
  (and its new value written out) before the objects are published, so the
  barrier that orders the pack also orders the ref value.
- `serve`'s idle auto-maintenance triggers on pending objects (loose objects
  and objects outside the largest pack) instead of loose objects only;
  `--maintenance-loose-threshold` keeps its name.
- modernc.org/sqlite v1.64.0 (SQLite 3.54.1). Its libc no longer parses
  `/etc/services` when a process starts: package initialization of the CLI
  went from 11 ms to 5 ms (median of 25 runs), on every call.
- Measured on the scale harness workload (one CLI process per call, each
  binary writing to its own copy of the repository, macOS):

  | Operation | 1 month, before → now | 1 year, before → now |
  | --- | --- | --- |
  | `doc get` | 43 ms / 78 MiB → 12 ms / 19 MiB | 510 ms / 521 MiB → 13 ms / 19 MiB |
  | `doc put` (now with `full` durability) | 28–79 ms / 24–80 MiB → 25 ms / 22 MiB | 994 ms / 552 MiB → 27 ms / 22 MiB |
  | `index sync` (full rebuild) | 2.3 s / 314 MiB → 0.8 s / 139 MiB | — |

  In a long-lived Go process (steady state, one month, interleaved runs) a put
  takes 3.5 ms with `ordered` and 12.5 ms with `full`, against 10.9 ms before
  without any flush: `full` is the only level that flushes the device, which
  is what surviving a power loss costs on Apple SSDs (5–9 ms per write). The
  rebuilt sidecar is byte-for-byte the same document set.
- Releases are cut from `vX.Y.Z` tags (or a manual run of the release
  workflow); merging to `main` no longer publishes a release and an npm
  package. Pre-release tags publish to npm under `next`.
- Exit codes: ref compare-and-swap contention and "repository is busy" are now
  `conflict` (exit 4, `retryable: true`) instead of internal (exit 1); schema
  violations, invalid `--durability`, ambiguous repository format and
  `--sidecar-path` without `--include-sidecar` are validation errors (exit 2).
- Auto-sync (`doc put/patch/delete/revert`, SDK `AutoSync`) is now
  safe fetch → write → sync. The system-git push fallback never reads stdin
  or prompts, captures its output, and no longer writes upstream config.
- Writes hold a shared repository lock (`ledgerdb.lock`); gc, maintenance and
  truncate hold it exclusively. `init` and `clone` set `gc.auto=0`,
  `receive.autogc=false` and `core.logAllRefUpdates=true`, and `init` points
  `HEAD` at `refs/heads/main` (it pointed at a `master` that never exists).
- A put writes each touched tree once (13 trees instead of 26 in the sharded
  layout); every object a write creates is reachable.
- Put and delete store the `state/` entry with the same bytes as the stream
  transaction (one git blob instead of two). `doc get` therefore returns the
  same `tx_hash` the write returned.
- `index watch` keeps running across transient errors (exponential backoff up
  to 1 minute) and exits 0 on SIGINT/SIGTERM. `ledgerdb_replication_lag_seconds`
  now means seconds since the last successful sync.
- `unique` index specs no longer block the sidecar: duplicates are recorded in
  `ledger_index_violations` (uniqueness is not enforced at write time).
- The SQLite sidecar always uses WAL with a 5 s busy timeout, so readers no
  longer make a sync fail. A `--db` path containing `?` is rejected.
- On Windows, where a file another handle holds open cannot be renamed over,
  deleted or created again, ref locks, ref updates and reads, and pack
  publication retry for up to about 0.6 s while another process or a virus
  scanner holds the file, as git for Windows does; fetch and push retry when
  go-git's ref listing meets a lock being renamed. Compaction deletes the
  packs it merged while no operation of its process can reopen them.
- Repository handles are cached per process (Go SDK, `serve`, `index watch`):
  decoded objects stay cached, and a repack or compaction done by another
  process is detected and picked up transparently.
- History reads are lazy: rehydration starts at the newest snapshot, so
  `maintenance snapshot` now bounds replay cost (1000 patches + snapshot:
  47 ms → 1 ms for the fallback read) and `doc log` pages read O(limit)
  transactions (cursor v2; v1 cursors are still accepted).
- `maintenance snapshot` counts transactions since the newest snapshot, so a
  second run no longer snapshots the same stream again.
- `truncate` says what it does: it records a plan and branches and removes no
  data (`status: "plan recorded (no data removed)"`).
- Go SDK index watch never blocks on unread result/error channels, retries
  transient errors with backoff, and `StopIndexWatch`/`Close` cannot deadlock.

### Storage contract

- A freshly created sidecar has different bytes (WAL journal mode,
  `ledger_index_meta`, `ledger_index_violations`). Consumers that fingerprint an
  empty `index.db` must update the fingerprint and any size limit. The sidecar
  left by an `index sync` that fails before opening the repository is now
  28,672 bytes, SHA-256
  `507da1b3a0c7f51e4a3e09d74aa35fe63065eeb1dcc8041a27de96b834b2fdd2`, with no
  `-wal`/`-shm` files (it was 20,480 bytes, `a83e00a6…`). A consumer
  that checks for an empty sidecar by hash or by a 20,480-byte size limit must
  update both. The file header records the version of the SQLite library
  that wrote it, so the hash changes with every SQLite upgrade; checking that
  the sidecar holds no documents is more robust than a hash.
- Writes add packs instead of loose objects. Both files are the standard
  version 2 formats (the index is byte-for-byte what `git index-pack` writes
  for the same pack) and every git and go-git reader handles them. Tools that
  decide when to gc by counting loose objects must count packs too
  (`pending_objects`).
- `state/` entries written by put/delete now carry `parent_hash` (same bytes as
  the stream transaction). Readers ignore it.
- `doctor`'s `packs` check warns at 64 packs and is critical at 256 (every
  write adds a pack; compaction keeps a few dozen).
- Collection names must be a single portable path component: no `/`, `\`,
  control characters, exotic Unicode spaces, or leading/trailing spaces;
  at most 128 bytes.

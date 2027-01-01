<!-- Generated from the LedgerDB source for v0.0.0-test by internal/tools/clidoc. The release workflow republishes this page for every release, so edits made on the wiki are lost: change the command help in internal/cli or internal/tools/clidoc/reference.md.tmpl instead. -->
# SDK CLI Reference

This page lists every command and flag of the `ledgerdb` command-line interface in **v0.0.0-test**. It is generated from the command definitions in the source each time a version is released, so it says what `ledgerdb <command> --help` says in that version. [Run Locally](Get-Started-Run-Locally) walks through the commands in the order a new repository needs them, and the [Go SDK](SDK-Go-SDK) and [TypeScript SDK](SDK-TypeScript-SDK) run the same operations from a program.

## Global flags

These flags apply to every command. A flag given on the command line takes precedence over its environment variable, and the environment variable over the default.

| Flag | Environment | Default | Description |
|---|---|---|---|
| `--durability string` | `LEDGERDB_DURABILITY` | `full` | Write durability: full (every acknowledged write survives a power loss), ordered (never corrupts; a power loss may lose the last writes), relaxed (bulk imports) |
| `--json` |  |  | Emit JSON output |
| `--log-format string` | `LEDGERDB_LOG_FORMAT` | `text` | Log format (text, json) |
| `--log-level string` | `LEDGERDB_LOG_LEVEL` | `info` | Log level (debug, info, warn, error) |
| `--repo string` |  | `.` | Path to the repository |
| `--sign` | `LEDGERDB_GIT_SIGN` |  | Sign git commits (requires gpg/ssh configuration) |
| `--sign-key string` | `LEDGERDB_GIT_SIGN_KEY` |  | Signing key id for git commit signing |
| `--sync` | `LEDGERDB_AUTO_SYNC` | `true` | Auto-fetch before writes and auto-push after |

`ledgerdb --version` prints the version, and `--help` (or `-h`) prints the help of any command.

## Environment variables

Besides the variables of the global flags above, LedgerDB reads these:

| Variable | Purpose |
|---|---|
| `LEDGERDB_GIT_TOKEN` | Token for HTTPS remotes, used by `clone`, fetch and push. When it is not set, `GITHUB_TOKEN` and then `GH_TOKEN` are used. |
| `LEDGERDB_GIT_USERNAME` | User name sent with the token. The default is `x-access-token`. |

When a fetch, push or clone fails to authenticate the user or the server, or to agree on SSH algorithms, LedgerDB runs it once more with the `git` command, so git's credential helpers and your SSH configuration, agent and known hosts apply. It never prompts: terminal, GUI and SSH prompts are disabled, so a missing credential fails instead of waiting.

## Output and exit codes

Commands print text meant for people. With `--json` they print JSON on stdout instead, and tools should always use it. [Storage Contract](Stability-Storage-Contract) lists the JSON fields and exit codes that tools can rely on.

| Exit code | `kind` | Meaning |
|---|---|---|
| 0 | | The command succeeded. |
| 1 | `internal` | Unexpected failure: I/O, git, or a bug. |
| 2 | `validation` | Invalid input: a flag, an argument, a JSON payload, a name, a schema violation, or a repository whose format cannot be determined. |
| 3 | `not_found` | The document, transaction or blob does not exist. A deleted document is reported as not found. |
| 4 | `conflict` | The repository changed under the command or is inconsistent: another writer, a busy repository, a sync conflict, or a failed integrity check. |

With `--json`, a command that fails prints one JSON object on stderr:

```json
{
  "code": 4,
  "kind": "conflict",
  "message": "...",
  "retryable": true
}
```

`retryable` is true when running the same command again can succeed without changing anything: the repository was busy, or another writer moved `main` first. When that writer changed the same document, running a `doc put` again replaces its version, so read the document first if that matters. A conflict that needs a decision, such as a document changed on both sides of a sync, is not retryable and carries a `details` object; for a sync conflict it lists the documents and the ref that keeps the local commits. Decide on `retryable` and `kind`, never on the message text.

`doctor` is the exception: its exit code is the health of the repository (0 ok, 1 warnings, 2 critical).

## Commands

| Command | Description |
|---|---|
| [`ledgerdb backup`](#ledgerdb-backup) | Create a sealed tar.gz backup of the repository |
| [`ledgerdb backup verify`](#ledgerdb-backup-verify) | Check a backup: hashes, restore into a temp dir, deep integrity verify |
| [`ledgerdb clone`](#ledgerdb-clone) | Clone a LedgerDB repository |
| [`ledgerdb collection`](#ledgerdb-collection) | Manage collections and schemas |
| [`ledgerdb collection apply`](#ledgerdb-collection-apply) | Create or update a collection schema |
| [`ledgerdb completion`](#ledgerdb-completion) | Generate the autocompletion script for the specified shell |
| [`ledgerdb completion bash`](#ledgerdb-completion-bash) | Generate the autocompletion script for bash |
| [`ledgerdb completion fish`](#ledgerdb-completion-fish) | Generate the autocompletion script for fish |
| [`ledgerdb completion powershell`](#ledgerdb-completion-powershell) | Generate the autocompletion script for powershell |
| [`ledgerdb completion zsh`](#ledgerdb-completion-zsh) | Generate the autocompletion script for zsh |
| [`ledgerdb diff`](#ledgerdb-diff) | Compare per-collection document state between two refs |
| [`ledgerdb doc`](#ledgerdb-doc) | Operate on documents |
| [`ledgerdb doc delete`](#ledgerdb-doc-delete) | Delete a document (tombstone) |
| [`ledgerdb doc get`](#ledgerdb-doc-get) | Read a document state |
| [`ledgerdb doc log`](#ledgerdb-doc-log) | Show document history |
| [`ledgerdb doc patch`](#ledgerdb-doc-patch) | Apply a JSON Patch delta |
| [`ledgerdb doc put`](#ledgerdb-doc-put) | Write a document snapshot |
| [`ledgerdb doc revert`](#ledgerdb-doc-revert) | Revert a document to a previous transaction |
| [`ledgerdb doctor`](#ledgerdb-doctor) | Report repository health (exit 0 ok, 1 warn, 2 critical) |
| [`ledgerdb index`](#ledgerdb-index) | External index operations |
| [`ledgerdb index sync`](#ledgerdb-index-sync) | Sync the SQLite index from the ledger |
| [`ledgerdb index watch`](#ledgerdb-index-watch) | Continuously sync the SQLite index |
| [`ledgerdb init`](#ledgerdb-init) | Initialize a LedgerDB repository |
| [`ledgerdb inspect`](#ledgerdb-inspect) | Decode internal blobs |
| [`ledgerdb inspect blob`](#ledgerdb-inspect-blob) | Decode a transaction blob by git object hash |
| [`ledgerdb integrity`](#ledgerdb-integrity) | Verify ledger integrity |
| [`ledgerdb integrity verify`](#ledgerdb-integrity-verify) | Verify hash chains and report corruption |
| [`ledgerdb maintenance`](#ledgerdb-maintenance) | Repository maintenance operations |
| [`ledgerdb maintenance gc`](#ledgerdb-maintenance-gc) | Run git garbage collection |
| [`ledgerdb maintenance run`](#ledgerdb-maintenance-run) | Pack refs and objects, expire reflogs, prune safely and compact the index |
| [`ledgerdb maintenance snapshot`](#ledgerdb-maintenance-snapshot) | Create snapshot txs for long patch chains |
| [`ledgerdb migrate`](#ledgerdb-migrate) | Run ordered schema migrations |
| [`ledgerdb migrate apply`](#ledgerdb-migrate-apply) | Apply pending migrations in order |
| [`ledgerdb migrate status`](#ledgerdb-migrate-status) | Report applied and pending migrations |
| [`ledgerdb push`](#ledgerdb-push) | Push local commits to origin |
| [`ledgerdb query`](#ledgerdb-query) | Query the SQLite sidecar index |
| [`ledgerdb query explain`](#ledgerdb-query-explain) | Run EXPLAIN QUERY PLAN against the SQLite sidecar |
| [`ledgerdb repair`](#ledgerdb-repair) | Repair repository metadata |
| [`ledgerdb repair manifest`](#ledgerdb-repair-manifest) | Write db.yaml from the repository's documents |
| [`ledgerdb repl`](#ledgerdb-repl) | Start an interactive REPL |
| [`ledgerdb restore`](#ledgerdb-restore) | Restore a repository from a sealed tar.gz backup |
| [`ledgerdb schema`](#ledgerdb-schema) | Manage JSON Schema files |
| [`ledgerdb schema scaffold`](#ledgerdb-schema-scaffold) | Emit a starter JSON Schema for a collection |
| [`ledgerdb serve`](#ledgerdb-serve) | Run a resident process that executes CLI requests sent as JSON Lines over stdio |
| [`ledgerdb stats`](#ledgerdb-stats) | Show repository operational summary |
| [`ledgerdb status`](#ledgerdb-status) | Show repository status |
| [`ledgerdb sync`](#ledgerdb-sync) | Integrate origin's main and publish local commits without discarding any |
| [`ledgerdb truncate`](#ledgerdb-truncate) | Record a history-truncation plan (no data is removed) |
| [`ledgerdb version`](#ledgerdb-version) | Print the CLI version, source commit and build date |

### `ledgerdb backup`

Create a sealed tar.gz backup of the repository.

The archive holds a git bundle of every ref, db.yaml, collections/ and migrations/, and backup.json, which records the sha256 of every archived file. It is written to a temporary file next to the destination, fsynced and only then renamed into place, so a failed backup never leaves a partial archive behind or replaces a previous one.

`--include-sidecar` adds a consistent snapshot (SQLite VACUUM INTO) of the index at `--sidecar-path`, taken safely while the index is in use. Restore never restores it: the index is rebuilt with `ledgerdb index sync`.

Check an archive with `ledgerdb backup verify <file>`.

```text
ledgerdb backup [flags]
ledgerdb backup [command]
```

| Flag | Default | Description |
|---|---|---|
| `--include-sidecar` |  | Include a consistent snapshot of the SQLite sidecar (off by default; it is rebuildable) |
| `-o, --output string` |  | Output tarball path (defaults to ledgerdb-backup-\<utc\>.tar.gz) |
| `--sidecar-path string` |  | Path to the SQLite sidecar to snapshot (requires `--include-sidecar`) |

Subcommands:

- [`verify`](#ledgerdb-backup-verify): Check a backup: hashes, restore into a temp dir, deep integrity verify

#### `ledgerdb backup verify`

Check that a backup archive can be restored.

Every hash recorded in backup.json is checked, the archive is restored into a temporary directory, `integrity verify --deep` runs on the result and the temporary copy is removed. Exits non-zero when the archive is invalid (exit 2) or the restored repository fails verification (exit 4).

```text
ledgerdb backup verify <file> [flags]
```

### `ledgerdb clone`

Clone a LedgerDB repository as a bare repository into path, by default a directory named after the last part of the URL. LedgerDB uses only main: the clone takes refs/heads/main, or the remote's HEAD when it has no main.

git does not version db.yaml, so clone writes it from the format detected in the documents, or with the defaults when there are no documents yet. When the documents do not settle the format, the clone is kept and the command fails, asking for `ledgerdb repair manifest`. Collection definitions (collections/) are not in git either: apply them again in the clone. The git settings are the same as after `ledgerdb init`. HTTPS remotes take their token from LEDGERDB\_GIT\_TOKEN, GITHUB\_TOKEN or GH\_TOKEN. When the in-process client cannot authenticate (an SSH remote that needs your SSH configuration, or credentials only a git credential helper has), clone runs once more with the git command, which never prompts.

```text
ledgerdb clone <url> [path] [flags]
```

### `ledgerdb collection`

Manage collections and schemas.

```text
ledgerdb collection [flags]
ledgerdb collection [command]
```

Subcommands:

- [`apply`](#ledgerdb-collection-apply): Create or update a collection schema

#### `ledgerdb collection apply`

Create or update a collection. `--schema` is checked to be a valid JSON Schema and stored as the collection's schema. `--indexes` declares the fields the SQLite sidecar indexes: a comma-separated list of fields, or a JSON array of {"name", "fields", "unique"} objects for composite and unique indexes. A unique index does not block indexing: duplicates are recorded in the sidecar's ledger\_index\_violations table.

Writes are not validated against the schema unless the collection enforces it: `--enforce-schema=true` makes every put, patch and revert validate the resulting document, `--enforce-schema=false` stops it, and leaving the flag out keeps the current setting.

The definition is stored in collections/\<name\>/ in the repository directory, outside the git history: backups include it, but clones do not.

```text
ledgerdb collection apply <name> [flags]
```

| Flag | Default | Description |
|---|---|---|
| `--enforce-schema` |  | Validate every written document against the schema (true/false; unchanged when omitted) |
| `--indexes string` |  | Index fields: comma-separated names or JSON array of {name,fields\[\],unique?} |
| `--schema string` |  | Path to JSON schema (required) |

### `ledgerdb completion`

Generate the autocompletion script for ledgerdb for the specified shell. See each sub-command's help for details on how to use the generated script.

```text
ledgerdb completion [command]
```

Subcommands:

- [`bash`](#ledgerdb-completion-bash): Generate the autocompletion script for bash
- [`fish`](#ledgerdb-completion-fish): Generate the autocompletion script for fish
- [`powershell`](#ledgerdb-completion-powershell): Generate the autocompletion script for powershell
- [`zsh`](#ledgerdb-completion-zsh): Generate the autocompletion script for zsh

#### `ledgerdb completion bash`

Generate the autocompletion script for the bash shell.

This script depends on the 'bash-completion' package. If it is not installed already, you can install it via your OS's package manager.

To load completions in your current shell session:

```text
source <(ledgerdb completion bash)
```

To load completions for every new session, execute once:

**Linux:**

```text
ledgerdb completion bash > /etc/bash_completion.d/ledgerdb
```

**macOS:**

```text
ledgerdb completion bash > $(brew --prefix)/etc/bash_completion.d/ledgerdb
```

You will need to start a new shell for this setup to take effect.

```text
ledgerdb completion bash
```

| Flag | Default | Description |
|---|---|---|
| `--no-descriptions` |  | disable completion descriptions |

#### `ledgerdb completion fish`

Generate the autocompletion script for the fish shell.

To load completions in your current shell session:

```text
ledgerdb completion fish | source
```

To load completions for every new session, execute once:

```text
ledgerdb completion fish > ~/.config/fish/completions/ledgerdb.fish
```

You will need to start a new shell for this setup to take effect.

```text
ledgerdb completion fish [flags]
```

| Flag | Default | Description |
|---|---|---|
| `--no-descriptions` |  | disable completion descriptions |

#### `ledgerdb completion powershell`

Generate the autocompletion script for powershell.

To load completions in your current shell session:

```text
ledgerdb completion powershell | Out-String | Invoke-Expression
```

To load completions for every new session, add the output of the above command to your powershell profile.

```text
ledgerdb completion powershell [flags]
```

| Flag | Default | Description |
|---|---|---|
| `--no-descriptions` |  | disable completion descriptions |

#### `ledgerdb completion zsh`

Generate the autocompletion script for the zsh shell.

If shell completion is not already enabled in your environment you will need to enable it.  You can execute the following once:

```text
echo "autoload -U compinit; compinit" >> ~/.zshrc
```

To load completions in your current shell session:

```text
source <(ledgerdb completion zsh)
```

To load completions for every new session, execute once:

**Linux:**

```text
ledgerdb completion zsh > "${fpath[1]}/_ledgerdb"
```

**macOS:**

```text
ledgerdb completion zsh > $(brew --prefix)/share/zsh/site-functions/_ledgerdb
```

You will need to start a new shell for this setup to take effect.

```text
ledgerdb completion zsh [flags]
```

| Flag | Default | Description |
|---|---|---|
| `--no-descriptions` |  | disable completion descriptions |

### `ledgerdb diff`

Compare the documents of two refs (commits, branches or tags) and list, per collection, the documents added, changed and removed from refA to refB. The state of each document at each ref is folded from the transactions reachable from it. Counts are always complete; `--limit` caps the documents listed per category and collection.

```text
ledgerdb diff <refA> <refB> [flags]
```

| Flag | Default | Description |
|---|---|---|
| `--collection string` |  | Limit results to one collection |
| `--limit int` | `50` | Maximum entries per category, per collection (0 = unlimited) |

### `ledgerdb doc`

Operate on documents.

```text
ledgerdb doc [flags]
ledgerdb doc [command]
```

Subcommands:

- [`delete`](#ledgerdb-doc-delete): Delete a document (tombstone)
- [`get`](#ledgerdb-doc-get): Read a document state
- [`log`](#ledgerdb-doc-log): Show document history
- [`patch`](#ledgerdb-doc-patch): Apply a JSON Patch delta
- [`put`](#ledgerdb-doc-put): Write a document snapshot
- [`revert`](#ledgerdb-doc-revert): Revert a document to a previous transaction

#### `ledgerdb doc delete`

Delete a document by writing a tombstone transaction. Nothing is erased: `ledgerdb doc log` still lists every revision, and `ledgerdb doc revert` can bring the document back. `ledgerdb doc get` then exits 3 (not found).

By default the write fetches origin first and syncs afterwards (see `--sync`). With `--json` it prints {"commit", "tx\_hash", "tx\_id"}.

```text
ledgerdb doc delete <collection> <doc_id> [flags]
```

#### `ledgerdb doc get`

Print the current version of a document, as canonical JSON. It is read from the state/ tree, or rebuilt from the transaction stream when the document has no state entry. A deleted or unknown document exits 3 (not found). With `--json` it prints {`doc`, "tx\_hash", "tx\_id", "op"}.

```text
ledgerdb doc get <collection> <doc_id> [flags]
```

#### `ledgerdb doc log`

List the transactions of a document, newest first, with the tx\_hash, tx\_id, parent\_hash, timestamp (Unix nanoseconds) and op of each. A page holds at most `--limit` entries; when the history goes on, the output carries a next\_cursor to pass as `--cursor` for the next page. With `--json` it prints {"entries": \[...\], "next\_cursor"}.

```text
ledgerdb doc log <collection> <doc_id> [flags]
```

| Flag | Default | Description |
|---|---|---|
| `--cursor string` |  | Opaque cursor returned by a previous page |
| `--limit int` | `100` | Maximum entries per page |

#### `ledgerdb doc patch`

Apply a JSON Patch (RFC 6902), from `--ops` (inline JSON array) or `--file`, to the current document. The patch is stored as a transaction linked to the previous one, and the state/ tree receives the patched document, so reads do not replay it. A collection that enforces its schema rejects a result that does not validate (exit 2).

By default the write fetches origin first and syncs afterwards (see `--sync`). With `--json` it prints {"commit", "tx\_hash", "tx\_id"}.

```text
ledgerdb doc patch <collection> <doc_id> [flags]
```

| Flag | Default | Description |
|---|---|---|
| `--file string` |  | Path to JSON Patch operations |
| `--ops string` |  | Inline JSON Patch operations |

#### `ledgerdb doc put`

Write the whole document, from `--payload` (inline JSON) or `--file`.

The JSON is canonicalized (members sorted as in RFC 8785, numbers kept as written) and stored as a TxV3 transaction whose parent is the document's previous transaction. The commit moves main with a compare-and-swap: when another writer moved main first, the write is retried with backoff, and the command exits 4 (retryable) if it keeps losing. A collection that enforces its schema rejects a document that does not validate (exit 2).

By default the write fetches origin first and syncs afterwards (see `--sync`). With `--json` it prints {"commit", "tx\_hash", "tx\_id"}.

```text
ledgerdb doc put <collection> <doc_id> [flags]
```

| Flag | Default | Description |
|---|---|---|
| `--file string` |  | Path to JSON document payload |
| `--payload string` |  | Inline JSON document payload |

#### `ledgerdb doc revert`

Write a new revision whose content is the document as of an earlier transaction, named by `--tx-id` or `--tx-hash` (see `ledgerdb doc log`). History is never rewritten: reverting to a tombstone deletes the document again, and reverting to any other transaction writes it in full.

By default the write fetches origin first and syncs afterwards (see `--sync`). With `--json` it prints {"commit", "tx\_hash", "tx\_id"}.

```text
ledgerdb doc revert <collection> <doc_id> [flags]
```

| Flag | Default | Description |
|---|---|---|
| `--tx-hash string` |  | Target transaction hash from doc log |
| `--tx-id string` |  | Target transaction ID from doc log |

### `ledgerdb doctor`

Inspects the repository without modifying it and reports one line per check:

```text
main_ref           refs/heads/main readable and pointing to a commit
manifest           db.yaml present and consistent with the documents tree
loose_objects      warn >= 5000, critical >= 50000 (run "ledgerdb maintenance run")
packs              warn >= 64, critical >= 256 pack files
stale_locks        git *.lock files older than 30s (crashed git processes)
gc_auto            gc.auto must be 0 so git never gcs concurrently with writers
remote             ahead/behind refs/remotes/origin/main
sidecar            ledger_index_state.last_commit vs main (with --db)
maintenance        last "maintenance run" outcome
```

The report status is the worst check status. Exit code: 0 ok, 1 warn, 2 critical. When the repository cannot be inspected at all, an error is printed on stderr (JSON with `--json`) and the usual error exit code is used.

```text
ledgerdb doctor [flags]
```

| Flag | Default | Description |
|---|---|---|
| `--db string` |  | Path to the SQLite index sidecar (enables the sidecar lag check) |

### `ledgerdb index`

External index operations.

```text
ledgerdb index [flags]
ledgerdb index [command]
```

Subcommands:

- [`sync`](#ledgerdb-index-sync): Sync the SQLite index from the ledger
- [`watch`](#ledgerdb-index-watch): Continuously sync the SQLite index

#### `ledgerdb index sync`

Bring the SQLite sidecar at `--db` up to date with main, once. The sidecar is a projection that can be rebuilt at any time: LedgerDB itself never reads it.

```text
--mode state    one row per document with its current version, read from
                the state/ tree; each sync applies only the documents that
                changed since the previous one (default)
--mode history  every transaction, replayed commit by commit
```

With `--fetch` (the default), origin's main is fetched first, and local main moves to it only when that discards nothing. The last indexed commit is recorded in the sidecar (ledger\_index\_state), so the next sync starts there. When that commit no longer exists, the sidecar is rebuilt in amend mode or with `--auto-rebuild`; otherwise the sync fails (exit 4).

```text
ledgerdb index sync [flags]
```

| Flag | Default | Description |
|---|---|---|
| `--auto-rebuild` |  | Reset and rebuild the index when its last indexed commit no longer exists (amend mode always does) |
| `--batch-commits int` | `1` | Commits per SQLite transaction (\>=1, history mode) |
| `--batch-docs int` | `2000` | Documents per SQLite transaction (\>=1, state mode) |
| `--db string` |  | Path to SQLite index database (required) |
| `--fast` |  | Relax SQLite durability for faster indexing |
| `--fetch` | `true` | Fetch remote updates before syncing |
| `--mode string` | `state` | Index source (history, state) |

#### `ledgerdb index watch`

Continuously sync the SQLite index.

A failed sync does not stop the watcher: the error is reported on stderr (also with `--quiet`) and in the metrics, and the sync is retried with exponential backoff starting at `--interval` and capped at one minute. Use `--exit-after-errors` to let a supervisor restart a watcher that keeps failing. SIGINT/SIGTERM stop the watcher cleanly with exit code 0.

```text
ledgerdb index watch [flags]
```

| Flag | Default | Description |
|---|---|---|
| `--audit-flush-interval duration` | `1s` | Interval between buffered audit-log flushes. |
| `--audit-log string` |  | Append JSON Lines audit records to the given path ('-' for stdout). Empty disables the audit log. |
| `--auto-rebuild` |  | Reset and rebuild the index when its last indexed commit no longer exists (amend mode always does) |
| `--batch-commits int` | `1` | Commits per SQLite transaction (\>=1, history mode) |
| `--batch-docs int` | `2000` | Documents per SQLite transaction (\>=1, state mode) |
| `--db string` |  | Path to SQLite index database (required) |
| `--exit-after-errors int` |  | Exit after N consecutive sync errors (0 keeps retrying with backoff) |
| `--fast` |  | Relax SQLite durability for faster indexing |
| `--fetch` | `true` | Fetch remote updates before syncing |
| `--interval duration` | `5s` | Polling interval for sync |
| `--jitter duration` |  | Add random jitter to the polling interval |
| `--metrics-addr string` |  | Bind Prometheus /metrics on host:port (use 'auto' for 127.0.0.1:9090). Empty disables metrics. |
| `--metrics-allow-public` |  | Allow binding the metrics endpoint to a non-loopback host (off by default). |
| `--mode string` | `state` | Index source (history, state) |
| `--once` |  | Run a single sync and exit |
| `--only-changes` |  | Only emit output when new data is applied |
| `--quiet` |  | Suppress output (errors are still reported) |

### `ledgerdb init`

Create a bare git repository at `--repo` and write its manifest, db.yaml.

The layout and the history mode are fixed for the life of the repository:

```text
--layout sharded       documents/<collection>/<aa>/<bb>/DOC_<hash>: two
                       levels of directories named after the hash (default)
--layout flat          documents/<collection>/DOC_<hash>
--history-mode append  every write adds a transaction file and a commit, so
                       the whole history stays readable (default)
--history-mode amend   every write replaces the document's transaction and
                       makes a commit without parent: only the latest state
                       stays reachable
```

git does not version db.yaml: a clone recreates it from the documents (see `ledgerdb clone`). init sets gc.auto=0, so git never starts a gc while LedgerDB writes; `ledgerdb maintenance run` does that work. With `--remote`, origin is configured, and writes then fetch from it and push to it (see `--sync`).

```text
ledgerdb init [flags]
```

| Flag | Default | Description |
|---|---|---|
| `--history-mode string` | `append` | History mode (append, amend) |
| `--layout string` | `sharded` | Stream layout (flat, sharded) |
| `--name string` |  | Database name |
| `--remote string` |  | Remote URL to configure as origin |

### `ledgerdb inspect`

Decode internal blobs.

```text
ledgerdb inspect [flags]
ledgerdb inspect [command]
```

Subcommands:

- [`blob`](#ledgerdb-inspect-blob): Decode a transaction blob by git object hash

#### `ledgerdb inspect blob`

Decode the TxV3 transaction stored in a git blob, given the blob's object hash (as "git ls-tree" shows it), and print its fields: tx\_hash, tx\_id, timestamp, collection, doc\_id, op, parent\_hash, schema\_version, and the snapshot or the patch.

```text
ledgerdb inspect blob <hash> [flags]
```

### `ledgerdb integrity`

Verify ledger integrity.

```text
ledgerdb integrity [flags]
ledgerdb integrity [command]
```

Subcommands:

- [`verify`](#ledgerdb-integrity-verify): Verify hash chains and report corruption

#### `ledgerdb integrity verify`

Verify every document stream: HEAD present, transactions decodable and valid, and the hash chain linked from the head without duplicates, cycles or orphans. Without `--incremental` or `--since` the verify is full and read-only.

`--deep` also replays every patch and checks that the state/ snapshot equals the document rebuilt from the stream (issue code state\_mismatch).

`--incremental` verifies only the streams changed since the last successful incremental run, recorded in refs/ledgerdb/verified (refs/ledgerdb/verified-deep with `--deep`), and advances that ref when no issue is found. The first run verifies everything.

`--since` \<commit\> verifies only the streams changed since a commit and records nothing.

By default the command exits 0 and reports issues in its output. With `--fail-on-issues` it exits 4 (conflict) when any issue is found, so schedulers and alerting can act on the exit code.

```text
ledgerdb integrity verify [flags]
```

| Flag | Default | Description |
|---|---|---|
| `--deep` |  | Rebuild documents by applying patches and compare them with state/ |
| `--fail-on-issues` |  | Exit with code 4 when any issue is found (default: report and exit 0) |
| `--incremental` |  | Verify only streams changed since the last incremental run (refs/ledgerdb/verified) and advance it |
| `--since string` |  | Verify only streams changed since this commit (records nothing) |
| `--workers int` |  | Parallel verification workers (0 = number of CPUs) |

### `ledgerdb maintenance`

Repository maintenance operations.

```text
ledgerdb maintenance [flags]
ledgerdb maintenance [command]
```

Subcommands:

- [`gc`](#ledgerdb-maintenance-gc): Run git garbage collection
- [`run`](#ledgerdb-maintenance-run): Pack refs and objects, expire reflogs, prune safely and compact the index
- [`snapshot`](#ledgerdb-maintenance-snapshot): Create snapshot txs for long patch chains

#### `ledgerdb maintenance gc`

Run git garbage collection under the exclusive repository lock: it waits for in-flight writes and holds new ones until it finishes (a writer waits up to 30s, then fails with a repository busy error).

```text
ledgerdb maintenance gc [flags]
```

| Flag | Default | Description |
|---|---|---|
| `--prune string` |  | Prune unreachable objects older than this date (git gc `--prune`). Default: git's own expiry (gc.pruneExpire, 2 weeks), which keeps objects of in-flight writes from other tools; "now" prunes everything unreachable (gc waits for LedgerDB writers either way) |

#### `ledgerdb maintenance run`

Runs routine repository maintenance while holding the exclusive repository lock (writers wait; the command fails with "repository is busy" after `--lock-timeout`):

```text
1. git pack-refs --all
2. git reflog expire --expire=90.days.ago --all
3. git repack: geometric (git >= 2.33, incremental otherwise); with --full,
   one pack of everything reachable plus a cruft pack (git >= 2.37) that
   keeps recently unreachable objects; then pack files and indexes left
   without their counterpart (no reader uses them) are deleted once they
   are an hour old
4. git prune --expire=2.weeks.ago (skipped when nothing is left loose)
5. git fsck --connectivity-only, with --fsck
6. SQLite PRAGMA wal_checkpoint(TRUNCATE) and PRAGMA optimize, with --db
```

Unreachable objects younger than 2.weeks.ago are always kept. The outcome is recorded in \<git dir\>/ledgerdb-maintenance.json (read by `ledgerdb doctor`). A failing fsck exits with code 4 after printing the result.

```text
ledgerdb maintenance run [flags]
```

| Flag | Default | Description |
|---|---|---|
| `--db string` |  | Path to the SQLite index sidecar to checkpoint and optimize |
| `--fsck` |  | Check object connectivity after repacking (git fsck `--connectivity-only`) |
| `--full` |  | Repack everything into one pack (slower; incremental geometric repack by default) |
| `--lock-timeout duration` | `2m0s` | How long to wait for in-flight writers |

#### `ledgerdb maintenance snapshot`

Write a snapshot transaction (op merge, holding the whole document) at the head of every document whose read would replay more than `--threshold` transactions since its newest self-contained one. Reads and index rebuilds then start from the snapshot. `--max` caps the snapshots written in one run, and `--dry-run` only lists the candidates.

Snapshots are ordinary writes: by default they fetch origin first and sync afterwards (see `--sync`).

```text
ledgerdb maintenance snapshot [flags]
```

| Flag | Default | Description |
|---|---|---|
| `--dry-run` |  | Report snapshot candidates without writing |
| `--max int` |  | Maximum snapshots to create (0 = unlimited) |
| `--threshold int` | `50` | Snapshot a document when a read would replay more than this many transactions |

### `ledgerdb migrate`

Run ordered schema migrations.

```text
ledgerdb migrate [flags]
ledgerdb migrate [command]
```

Subcommands:

- [`apply`](#ledgerdb-migrate-apply): Apply pending migrations in order
- [`status`](#ledgerdb-migrate-status): Report applied and pending migrations

#### `ledgerdb migrate apply`

Apply, in order, the migrations in the repository's migrations/ directory that the manifest does not list as applied. Each migration is a file named NNNN\_slug.json holding {`collection`, `schema`, "indexes"}, and applying it is a `ledgerdb collection apply` of that collection. The names of applied migrations are recorded in db.yaml (applied\_migrations). `--target` stops after the migration with that number, and `--dry-run` only lists what would run.

```text
ledgerdb migrate apply [flags]
```

| Flag | Default | Description |
|---|---|---|
| `--dry-run` |  | Preview migrations that would be applied |
| `--target int` |  | Apply up to this migration number (0 = apply all) |

#### `ledgerdb migrate status`

List the migrations already applied, as recorded in db.yaml, and the ones in the migrations/ directory that are still pending.

```text
ledgerdb migrate status [flags]
```

### `ledgerdb push`

Push local main to origin as a fast-forward. Writes push by themselves unless `--sync=false` is set; push publishes the commits made that way. A push never overwrites origin: when origin's main has moved, it fails with a conflict (exit 4), and `ledgerdb sync` integrates both sides. Without an origin there is nothing to do.

```text
ledgerdb push [flags]
```

### `ledgerdb query`

Query the SQLite sidecar index.

```text
ledgerdb query [flags]
ledgerdb query [command]
```

Subcommands:

- [`explain`](#ledgerdb-query-explain): Run EXPLAIN QUERY PLAN against the SQLite sidecar

#### `ledgerdb query explain`

Show how SQLite would run a query on the sidecar: the SQL runs under EXPLAIN QUERY PLAN, on a read-only connection, and the plan is printed as a tree. Use it to check that a query uses the indexes declared with `ledgerdb collection apply`.

```text
ledgerdb query explain <sql> [flags]
```

| Flag | Default | Description |
|---|---|---|
| `--db string` |  | Path to SQLite index database (defaults to \<repo\>/index.db) |

### `ledgerdb repair`

Repair repository metadata.

```text
ledgerdb repair [flags]
ledgerdb repair [command]
```

Subcommands:

- [`manifest`](#ledgerdb-repair-manifest): Write db.yaml from the repository's documents

#### `ledgerdb repair manifest`

Write db.yaml (which git does not version, so clones lack it) from the stream format detected in the documents on refs/heads/main.

Layout and history mode come from `--layout`/`--history-mode`, else from the documents, else from the existing db.yaml, else the defaults (sharded, append). Name, created\_at and applied\_migrations of an existing db.yaml are kept. A value that contradicts the documents or a readable db.yaml is only written with `--force`; when collections disagree on the format, pass both `--layout` and `--history-mode` together with `--force`.

```text
ledgerdb repair manifest [flags]
```

| Flag | Default | Description |
|---|---|---|
| `--force` |  | Write even when it contradicts the documents or the existing db.yaml |
| `--history-mode string` |  | History mode to record (append, amend); detected when omitted |
| `--layout string` |  | Stream layout to record (flat, sharded); detected when omitted |

### `ledgerdb repl`

Read ledgerdb commands line by line and run each one: the line `doc get tasks t-1` runs `ledgerdb doc get tasks t-1`. `--repo` and `--json`, given to repl, apply to every line that does not set them. Words can be quoted with double or single quotes. Type \\h for help, and \\q or exit to quit. With `--script` the lines come from a file, and the REPL ends at its end: a line that fails does not stop the ones after it, and the command then exits with the code of the first line that failed.

```text
ledgerdb repl [flags]
```

| Flag | Default | Description |
|---|---|---|
| `--script string` |  | Read commands from a file non-interactively |

### `ledgerdb restore`

Restore a repository from a backup archive (format v1 or v2).

Every hash recorded in the archive is checked before anything is written. The git data, db.yaml, collections/ and migrations/ are restored into an empty or new `--target` directory and `integrity verify --deep` runs on the result unless `--skip-verify` is given; on any failure the target is cleaned up again.

The SQLite sidecar is never restored, even when the archive contains one: rebuild it with `ledgerdb index sync --repo <target> --db <path>`.

```text
ledgerdb restore [flags]
```

| Flag | Default | Description |
|---|---|---|
| `-i, --input string` |  | Backup tarball path (required) |
| `--skip-verify` |  | Skip post-restore integrity verification (not recommended) |
| `--target string` |  | Target directory (default: ./restored-\<utc\>) |

### `ledgerdb schema`

Manage JSON Schema files.

```text
ledgerdb schema [flags]
ledgerdb schema [command]
```

Subcommands:

- [`scaffold`](#ledgerdb-schema-scaffold): Emit a starter JSON Schema for a collection

#### `ledgerdb schema scaffold`

Write a starter JSON Schema for a collection to schemas/\<name\>.json, to `--output`, or to stdout with `--output` -. The default schema requires id, created\_at and updated\_at and allows no other properties than the ones it lists; `--minimal` writes only "type": "object". An existing file is kept unless `--force` is given. Edit the file, then pass it to `ledgerdb collection apply --schema`.

```text
ledgerdb schema scaffold <name> [flags]
```

| Flag | Default | Description |
|---|---|---|
| `--force` |  | Overwrite existing file |
| `--minimal` |  | Emit a minimal schema (just type: object) |
| `-o, --output string` |  | Output path (use '-' for stdout; default schemas/\<name\>.json) |

### `ledgerdb serve`

Reads one JSON request per line from stdin and writes one JSON response per line to stdout. Requests run sequentially, in-process, each on a fresh command tree, so repository handles and pack indexes are loaded once:

```text
request:  {"id": <any JSON>, "args": ["--json", "doc", "get", "c", "id"], "stdin": "<optional>"}
response: {"id": <same id>, "exit_code": 0, "stdout": "...", "stderr": "..."}
```

A response carries exactly what a CLI process run with the same arguments would print and its exit code (errors as JSON on stderr with `--json`). Output that is not valid UTF-8 is base64-encoded and flagged with "stdout\_encoding"/"stderr\_encoding": "base64". Requests without `--repo` use the serve `--repo`. Malformed requests get exit\_code 2 and a validation error. `serve`, `repl` and `index watch` are rejected.

`--index-db`: after any request that moves refs/heads/main of the serve repository, or after a successful doc put/patch/delete/revert, maintenance snapshot, sync, collection apply, migrate apply or restore, serve runs `index sync --mode state --fetch=false --fast` in-process and reports it in "index\_sync": {"ok": true, "last\_commit": "..."} so the sidecar is always at main (write-through).

`--auto-maintenance`: when no request arrived for `--maintenance-idle` and at least `--maintenance-loose-threshold` objects were written since the last maintenance (objects outside the largest pack, loose ones included), `maintenance run` (incremental) executes between requests.

EOF on stdin ends the process with exit code 0; SIGINT/SIGTERM end it after the in-flight request. stdout carries protocol lines only; logs go to stderr.

```text
ledgerdb serve [flags]
```

| Flag | Default | Description |
|---|---|---|
| `--auto-maintenance` | `true` | Run maintenance when idle and written objects pile up |
| `--index-db string` |  | SQLite sidecar to keep at main after every write (write-through) |
| `--maintenance-idle duration` | `30s` | Idle time before maintenance may run |
| `--maintenance-loose-threshold int` | `5000` | Objects written since the last maintenance (loose or outside the largest pack) that make idle maintenance due |
| `--stdio` |  | Speak JSON Lines over stdin/stdout (required) |

### `ledgerdb stats`

Summarize the repository: disk usage, git objects (loose objects and packs), the manifest, per collection the number of documents, the time of the last write and the average and maximum chain depth (sampled over part of the streams), and how far main is ahead of or behind origin's main.

A deep chain means reads replay many transactions: run `ledgerdb maintenance snapshot`. Many loose objects or packs call for `ledgerdb maintenance run`; `ledgerdb doctor` checks both.

```text
ledgerdb stats [flags]
```

| Flag | Default | Description |
|---|---|---|
| `--collection string` |  | Limit collection-level stats to one collection |

### `ledgerdb status`

Print the repository path, whether it is bare, the commit main points to, and the manifest: name, version, layout, history mode and creation time. There is no head before the first write, and the manifest is reported missing when db.yaml does not exist.

```text
ledgerdb status [flags]
```

### `ledgerdb sync`

Fetch origin's main, integrate it and push local commits.

Local main only fast-forwards, or, when both sides have new commits, the local commits are replayed on top of origin's main with their transaction bytes unchanged. A document changed on both sides is a conflict:

```text
fail    stop and leave local main untouched (default)
theirs  keep origin's version of each conflicting document
ours    write the local version on top of origin's version
```

Before any resolution the local tip is saved under refs/ledgerdb/conflicts/, so local commits are never lost.

```text
ledgerdb sync [flags]
```

| Flag | Default | Description |
|---|---|---|
| `--on-conflict string` | `fail` | Documents changed locally and remotely: fail, theirs or ours |

### `ledgerdb truncate`

Plan the truncation of history older than a threshold and record the plan.

Truncate does NOT remove data or rewrite history. With `--yes` it creates two branches and leaves main untouched:

```text
ledgerdb-backup-pretruncate-<utc>  safety branch at main's current tip
ledgerdb-truncated-<utc>           a commit on top of main (same tree) whose
                                   message records the plan
```

"dropped\_tx" counts the transactions a future history compaction would drop; today every transaction stays in the repository. Use `--dry-run` to preview the plan without recording anything.

```text
ledgerdb truncate [flags]
```

| Flag | Default | Description |
|---|---|---|
| `--before string` |  | Threshold: ISO-8601 timestamp, tx\_id, or Unix time (seconds, ms, µs or ns, inferred from magnitude) |
| `--collection string` |  | Limit the plan to a single collection |
| `--dry-run` |  | Report the plan without recording anything |
| `--yes` |  | Confirm recording the plan and safety branches (required outside `--dry-run`; no data is removed) |

### `ledgerdb version`

Print the version, the source commit and the build date stamped into the binary. With `--json` it prints {`version`, "commit", "date"}. `ledgerdb --version` prints the version alone.

```text
ledgerdb version [flags]
```

## See also

- [Go SDK](SDK-Go-SDK) and [TypeScript SDK](SDK-TypeScript-SDK): the same operations from a program.
- [REPL and Query Explain](SDK-REPL-And-Query-Explain): `ledgerdb repl` and `ledgerdb query explain` in practice.
- [Maintenance Runbook](Ops-Maintenance-Runbook): which commands to run, and when, to keep a repository healthy.
- [Storage Contract](Stability-Storage-Contract): the JSON output and exit codes that tools can rely on.

---

This page is generated from the LedgerDB source for every release, and changes made on the wiki are overwritten. To change it, edit the command help in [`internal/cli`](https://github.com/osvaldoandrade/ledgerdb/tree/main/internal/cli) or the page template, [`internal/tools/clidoc/reference.md.tmpl`](https://github.com/osvaldoandrade/ledgerdb/blob/main/internal/tools/clidoc/reference.md.tmpl).

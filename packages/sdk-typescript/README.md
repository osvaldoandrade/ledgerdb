# LedgerDB TypeScript SDK (CLI Bridge)

This package wraps the `ledgerdb` CLI to avoid FFI in Node/TypeScript.
It downloads a prebuilt `ledgerdb` binary on install.

## Install

```bash
npm config set @osvaldoandrade:registry https://npm.pkg.github.com

npm install @osvaldoandrade/ledgerdb
```

## Usage

```ts
import { LedgerDBClient } from "@osvaldoandrade/ledgerdb";

const client = new LedgerDBClient({
  repoPath: "/path/to/ledgerdb.git",
});

await client.put("tasks", "task_0001", {
  title: "Ship v1",
  status: "todo",
});

const doc = await client.get("tasks", "task_0001");
console.log(doc);

await client.indexSync();
client.startIndexWatch();
```

Relative paths (`repoPath`, and `dbPath` wherever an option takes one) are
resolved against the working directory of the Node process, not against the
repository the CLI runs in. The sidecar defaults to `index.db` inside the
repository.

## Document history

`log()` resolves with every transaction of a document, newest first. The CLI
returns a history in pages, 100 transactions each unless a limit is given;
`log()` follows the cursor of each page until it reaches the first
transaction of the document.

To read a long history one page at a time, use `logPage()`. Pass the
`nextCursor` of a page as `cursor` to get the next one; the last page has no
`nextCursor`.

```ts
let cursor: string | undefined;
do {
  const page = await client.logPage("tasks", "task_0001", { limit: 500, cursor });
  for (const entry of page.entries) {
    console.log(entry.tx_id, entry.op);
  }
  cursor = page.nextCursor;
} while (cursor);
```

An entry's `timestamp` is in nanoseconds since the Unix epoch, which a
JavaScript number cannot hold exactly: it is rounded to a multiple of 256 ns.
`timestamp_ns` is the same value as a string with every digit, for
`BigInt(entry.timestamp_ns)`.

## Resident mode

By default the client starts one `ledgerdb serve --stdio` process on first use
and sends every command to it as a JSON line. The repository and its pack
indexes are loaded once instead of once per call, so latency stays flat as the
repository grows. Concurrent calls are queued and answered in order.

- Binaries without `serve` (older releases) are detected on startup and the
  client falls back to one process per call, as before.
- An idle client does not keep Node alive; when Node exits, the server sees
  EOF and exits too. Call `await client.close()` to stop it explicitly (later
  calls run one process per call).
- If the server dies, the in-flight request is rejected (it is never retried,
  since it may have been applied) and the next call starts a new server.
- Disable it with `resident: false` or `LEDGERDB_RESIDENT=0`.

```ts
const client = new LedgerDBClient({
  repoPath: "/path/to/ledgerdb.git",
  resident: {
    indexWriteThrough: true, // keep index.dbPath at main after every write
    autoMaintenance: true, // pack loose objects when idle (binary default)
    maintenanceIdleMs: 30_000,
    maintenanceLooseThreshold: 5000,
  },
});
```

With `indexWriteThrough`, every write is followed by an in-process
`index sync --mode state`, so the SQLite sidecar can be queried right after
the write resolves, without a separate `indexSync()`.

## Errors

Failed commands reject with `LedgerDBCommandError` (an `Error` with the same
message as before) exposing `exitCode`, `stdout`, `stderr` and `kind` (the
CLI error kind: `not_found`, `validation`, `conflict`, `internal`).

## Maintenance and health

```ts
const result = await client.maintain({ fsck: true }); // ledgerdb maintenance run
const report = await client.doctor(); // ledgerdb doctor
if (report.status !== "ok") {
  console.warn(report.checks.filter((check) => check.status !== "ok"));
}
```

`maintain()` packs refs and objects, expires old reflog entries, prunes
unreachable objects older than two weeks and checkpoints the sidecar.
`doctor()` resolves with the report for `warn` and `critical` as well; it only
rejects when the repository cannot be inspected.

## Binary download

The postinstall script downloads the CLI of the package's own version:
version X.Y.Z installs the binary of release vX.Y.Z. The release asset is
named:

```
ledgerdb-<platform>-<arch>
```

Supported values:
- platform: `darwin`, `linux`, `windows`
- arch: `amd64`, `arm64`

### Overrides

- `LEDGERDB_BIN`: use a preinstalled binary and skip download.
- `LEDGERDB_SKIP_DOWNLOAD=1`: skip download.
- `LEDGERDB_RELEASE_TAG`: override the GitHub release tag (defaults to `v<version>`).
- `LEDGERDB_DOWNLOAD_BASE`: override the download base URL.

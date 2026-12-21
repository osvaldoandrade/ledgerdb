# ADR: Pack reader and one pack per write

Status: Accepted, 2026-12-21.

## Context

The scale harness reproduces a measured team workspace: about 1,065 writes per day, about 17 new git objects per write in the sharded layout. Two costs grew with the age of the repository or with the number of objects a write creates.

**Reads paid for the whole repository.** go-git decodes every pack index of the repository into memory, and builds a reverse offset-to-hash map of every packed object, the first time a process reads a packed object or asks whether one exists. go-git v5.19 also verifies the SHA-1 of every index on open. A process that reads one document therefore paid time and memory proportional to everything ever written:

| Repository age | Packed objects | Cold `doc get`, original | After the go-git v5.19 security update |
| --- | --- | --- | --- |
| 1 month | 532 K | 43 ms / 78 MiB | 61 ms / 80 MiB |
| 1 year | 6.46 M | 510 ms / 521 MiB | 799 ms / 524 MiB |

Writes paid the same price, because they check whether each new object already exists.

**Writes paid per object.** Each new object was a loose file. On APFS each one cost a create, a write, a close, a rename and a directory flush (about 0.3 ms under load), and in full durability also its own flush. Thirteen of the seventeen objects of a write are trees. The ref update added two full device flushes.

## Decision

1. **LedgerDB reads packs itself** (`internal/infra/packread`).
   - It binary searches each `.idx` on disk with positioned reads: the 1 KiB fan-out is read on open and names and offsets only where the search probes.
   - After 256 lookups it keeps every 256th name in memory (0.5 MiB for 6.5 M objects), so bulk readers do one block read per lookup.
   - It inflates only the requested object and its delta bases, and caches recent bases. Every offset, size and delta instruction is bounds checked, and every zlib stream is checked against its declared size and checksum.
   - Packs are searched before loose objects, as git does.
   - Loose objects, alternates, version 1 indexes, objects of 512 MiB or more, and anything the reader reports as corrupt or unsupported are left to go-git.
   - The reader is fuzzed, and tested object by object against `git cat-file` on packs with offset deltas, ref deltas, several packs and repacks.
2. **A write stores its objects in one pack** (`gitrepo/packwrite.go`): whole objects, zlib level 1 (git's default for loose objects), and an index identical to what `git index-pack` produces.
3. **Compaction merges small packs** (`gitrepo/packcompact.go`).
   - It runs once there are 24 packs below 256 MiB and uses git's geometric policy: merge the smallest packs until the rest form a progression with factor 2.
   - Whole-object entries are copied byte for byte after a CRC32 check; delta entries are resolved.
   - It adds the merged pack, orders it before anything else, and only then deletes the sources. It holds the repository lock shared (never at the same time as maintenance) and its own lock, so writers and readers keep running.
   - One-shot CLI processes compact inline, after the write is acknowledged. The Go SDK and `serve` compact on a background goroutine.
4. **One durability protocol for all writes.**
   1. The ref lock is created and the new value written out first.
   2. The pack and index are written out, and one write barrier orders all of it.
   3. The files are renamed into place.
   4. The ref moves.
   5. In `full` durability one device flush follows; `ordered` writes the directory out instead.

   The CLI and `serve` default to `full`, which costs less than the original code's unflushed writes on that path. The Go SDK defaults to `ordered`: on macOS `full` costs about 12.5 ms per write in a long-lived process against 10.9 ms for the original code without any flush, while `ordered` costs 3.5 ms and still never corrupts the repository.

## Consequences

Measured with each binary writing to its own copy of the repository, one CLI process per call, on macOS:

| | 1 month | 1 year |
| --- | --- | --- |
| Cold `doc get` | 12 ms / 19 MiB | 13 ms / 19 MiB |
| Cold `doc put`, `full` durability | 25 ms / 22 MiB | 27 ms / 22 MiB |
| Full sidecar rebuild | 0.8 s / 139 MiB | |

- **Latency no longer depends on the age of the repository.** Most of a cold call is now starting the process; the SQLite update removed about 6 ms of library initialization from it.
- **Fewer files and fsyncs per write.** A write creates 2 files instead of about 17. In `full` durability it does 4 writeouts, one barrier and one device flush, where it did about 35 writeouts (one per object and per object directory), one barrier and two device flushes.
- **The repository holds fewer files** between maintenance runs. Disk use before maintenance is the same as with loose objects, because neither is delta compressed. Maintenance still decides the size on disk.
- **Maintenance triggers change.** Pack count and `pending_objects` replace loose-object counts. The `pack_index_memory` doctor check was removed, because nothing loads pack indexes any more.
- **Windows:** a pack another process keeps open cannot be deleted. Compaction leaves it, and a later compaction deletes it.
- **Linux:** every writeout is a full fsync, so a write in `full` durability does five. A batched writeout (`sync_file_range` and one fsync, as git does in batch mode) would cut that to about three. It is not done yet.

## Alternatives rejected

- **Writing loose objects in parallel.** Measured at 1.5–1.8× on APFS, against about 8× for one pack.
- **Memory-mapping the indexes.** go-git rewrites an index in place when a fetch receives a pack it already has. A mapped file that shrinks raises SIGBUS and kills the process.
- **Running `git cat-file --batch`.** It needs a git binary at run time and costs a process per call.
- **Waiting for go-git v6.** It is not released, and v5.19 made opening slower.
- **Packs without compaction.** Lookups degrade with the number of packs, and nothing guarantees that maintenance runs on desktops.

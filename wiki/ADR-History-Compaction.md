# ADR: History Compaction for Cold Document Streams

> **Status:** Proposed (December 2026). Design only, nothing is implemented yet. This is Phase 4 ("history growth") of the hardening plan; it needs a product decision before code.

## Context

In `append` history mode every write adds a file to the document's stream, and the files never leave the head tree:

```
documents/<collection>/<aa>/<bb>/DOC_<sha256(collection/doc_id)>/
  HEAD                          -> "tx/<unixnano>_<op>.txpb"
  tx/<unixnano>_<op>.txpb       one TxV3 blob per write, chained by ParentHash
state/<collection>/<aa>/<bb>/DOC_<hash>/
  HEAD, tx/current.txpb         materialized latest document (or tombstone)
```

A production team workspace measured over 16 days had 17,032 commits (about 1,065 a day), 4,392 documents and 285k git objects. Most of the weight comes from hot documents of 140 to 260 KB that are rewritten in full up to 400 times while a workflow runs, then never written again. At that rate a fresh clone grows by about 1 GB a year, and every CLI process loads pack indexes proportional to the object count.

Shallow clones do not help today. All revisions live in the head tree, so even `git clone --depth 1` downloads every revision ever written.

Constraints:

- **No history rewrite.** Existing clones, signed commits, sync and the audit trail all depend on stable commits.
- **The frozen format stays as it is.** That covers the stream and state paths, the `HDSHash`, and tree roots limited to `documents` and `state`. New behavior must be additive.
- **Direct readers must keep working.** The main desktop consumer reads only `state/` and the SQLite sidecar. It also has two other dependencies:
  - It infers the history mode by looking for `tx/current.txpb` in one sampled `documents/` stream, the same rule `DetectStreamFormat` uses.
  - Its bootstrap refuses any tree root other than `documents` and `state`.
- **LGPD requests must be answerable.** Personal-data erasure has to be possible, which today means rewriting history.

## Decision

### 1. Compact cold streams with a normal commit

A new maintenance command, sketched below, compacts streams selected by document-ID prefix:

```
ledgerdb maintenance compact --collection <c> --prefix <doc-id prefix> \
  --cold-after 30d [--dry-run] [--json]
```

1. **Select.** A stream is eligible when all of the following hold:
   - its document ID matches the prefix (the ID is decoded from the head tx, because paths are hashed);
   - its newest tx is older than `--cold-after`;
   - it holds more than one tx file.
2. **Choose the base.** The base is the newest self-contained tx at or below `HEAD`: a `put`, a `merge` carrying a snapshot, or a `delete`. If none exists, first append one exactly like `maintenance snapshot` does (a `merge` with the materialized document).
   - The base keeps the `<unixnano>_<op>.txpb` naming.
   - It is never named `current.txpb`, which readers interpret as `amend` mode.
3. **Prune.** Remove every tx file older than the base from `tx/`. The base and everything after it stay byte-for-byte identical, so tx hashes, tx IDs and the `ParentHash` links of the retained tail do not change.
4. **Mark.** Add a checkpoint marker at the stream root, `DOC_<hash>/CHECKPOINT`, written as canonical JSON:
   ```json
   {"version":1,"base":"<sha256 of base tx>","base_parent":"<base ParentHash>",
    "root":"<sha256 of the stream's first tx>","pruned":399,"source_commit":"<main before compaction>"}
   ```
   - The marker sits outside `tx/` and under no new tree root, so today's readers, which list only `*.txpb` files and read `HEAD` explicitly, ignore it.
   - `source_commit` is an ancestor of the compaction commit whose tree still holds the full chain.
   - A second compaction keeps `root` and points `source_commit` at the commit before it, which forms a chain of checkpoints.
5. **Commit.** Everything goes into ordinary commits, with a message such as `ledgerdb compact <prefix> (<n> streams)`.
   - Each commit is bounded to N streams, which bounds both the tree rewrite and the sync conflict surface.
   - Commits are written under the exclusive repository lock and advance `main` through the same ref compare-and-swap as every other write.
   - `state/` is never touched.

Compaction is explicit and off by default. Automatic triggering from `maintenance run` is a follow-up.

### 2. Make readers checkpoint-aware first

These changes ship, and must be deployed to every team member, before the command is enabled:

- **Chain walking.** A stream with a `CHECKPOINT` is rooted at `base`. Read paths already stop at the first self-contained tx. A missing parent is accepted only when it equals `base_parent`.
- **`integrity verify`.** It verifies `HEAD → base` and checks that the marker's `base` and `base_parent` match. A new `--history` flag loads `source_commit` when it is present and verifies the pruned chain from `root` to `base`, so audits can run on any full clone or backup.
- **`doc log`.** The log stops at the base, and its last page reports `compacted` and `source_commit` (additive JSON).
- **`doc revert`.** Reverting to a pruned tx fails with a `not_found` error that names `source_commit`.
- **`index sync --mode history`.** It ignores removed tx files and `CHECKPOINT` files. State mode, which desktop consumers use, sees no change at all.

### 3. Shallow clones for new members

`ledgerdb clone --depth 1` (or `--shallow-since`) becomes worthwhile once cold streams are compacted. The head tree then holds `state/` plus short retained tails, so a new member downloads roughly the live data instead of every revision.

Full history stays on the remote, in full clones and in backups, and `integrity verify --history` and point-in-time work require one of those. Shallow fetch and push must be validated with go-git, which has limited shallow support; where it falls short, clone and fetch fall back to the system git.

### 4. Erasure (LGPD) is a separate mechanism

Compaction is not erasure. Pruned blobs stay reachable from older commits, in every full clone and in backups.

- **Forward path: crypto-shredding.** Payloads of designated collections or fields are encrypted, opt-in, with per-subject or per-document keys stored outside the repository. Erasing a subject means destroying their key.
  - History, hashes and signatures stay valid.
  - The sidecar holds decrypted rows, so it is purged and rebuilt.
- **Data written in plaintext before adoption** can only be erased by rewriting history. That is an exceptional, coordinated procedure (a runbook, re-clone of every member), not a product feature.

## Consequences

**Positive**

- **The head tree tracks live data, not total writes.** A cold 400-revision document of about 200 KB drops from roughly 80 MB in the head tree to about 200 KB. Together with shallow clones, new members start small.
- **Nothing is rewritten.** Existing clones fast-forward as usual, and signatures and the full audit trail remain in history.
- **Direct readers of `state/` and the sidecar are unaffected.**
  - `state/` blobs never change.
  - Tree roots stay `documents` and `state`.
  - The base tx naming keeps history-mode detection correct.
  - Compaction commits produce no `state/` diff.

**Negative**

- **Older binaries are partly compatible.** They still read and write compacted documents (both paths read `state/` first). But `doc log`, `doc revert` and `integrity verify` report `chain_invalid` (missing tx) for compacted streams. The rollout order is therefore mandatory: deploy checkpoint-aware binaries everywhere, then compact. Because `db.yaml` does not travel with the repository, this gate is documented and enforced by people, not by the format.
- **The remote does not shrink.** History is kept, so only clone size and per-process cost go down.
- **Full-history operations need a full clone.** That covers deep audits, `--history` verification, revert past the base and point-in-time recovery.
- **Compaction can race with writers.** A write to a stream that is being compacted conflicts under `ledgerdb sync`, because the same stream changed on both sides. Selecting only cold streams makes this rare. Compaction commits are derived data: on conflict they are dropped and recomputed after integrating.

## Alternatives considered

- **Rewrite or squash old history (filter-repo, grafts).** This gives the smallest repository, but it breaks every clone, consumers' bootstrap reconciliation, signatures and the audit trail. It is kept only as the last-resort erasure procedure for legacy plaintext data.
- **Rely on shallow clones alone.** This is ineffective in `append` mode, because every revision is in the head tree.
- **Use `amend` history mode.** It already bounds the tree to one tx per document, but it is fixed at `init`, keeps per-document history only in commits, and cannot convert existing `append` repositories.
- **Archive cold history in a side ref or a second repository.** This keeps `main` small but adds a second source of truth with its own transport and backup paths. `source_commit` already points into `main`'s own history.
- **Store checkpoint metadata under a new tree root (for example `meta/`).** This is rejected because consumers refuse tree roots other than `documents` and `state` (see [Storage Contract](Stability-Storage-Contract)).
- **Patch-based writes for hot documents.** They reduce new growth but change client behavior and leave existing history as is. They complement compaction; they do not replace it.

## Open questions

- Retention policy: who sets `--cold-after` per prefix, and whether `maintenance run` should compact automatically.
- How auditors verify `source_commit` in environments that only have shallow clones (signed checkpoint commits, or a designated full-history mirror).
- Key custody and recovery for crypto-shredding in desktop-only teams.

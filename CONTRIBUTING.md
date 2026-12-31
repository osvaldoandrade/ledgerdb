# Contributing to LedgerDB

Thank you for your interest in contributing to LedgerDB. This document explains
how to set up a development environment, the conventions we follow, and how to
get your changes merged.

LedgerDB is a Git-native immutable document database written in Go. The core
storage layer is intentionally small; most of the complexity lives in the CLI
and SDKs. Contributions of any size are welcome, from typo fixes to new
storage features.

---

## 1. Development environment

### 1.1 Toolchain

`go.mod` names two Go versions, and each has its own job:

- **The `go` line (Go 1.26) is the oldest Go release that builds LedgerDB and
  its Go SDK.** Applications that embed the SDK build with their own Go, so
  this line is a promise to them. The `minimum Go` CI job builds and tests
  with that release, and fails when a dependency update raises the line.
  Raise it only on purpose, together with `MIN_GO` in
  `.github/workflows/ci.yml`, and never past the oldest Go release that the
  Go team still supports (see the [release policy](https://go.dev/doc/devel/release#policy)).
- **The `toolchain` line (go1.27.5) is the Go that release binaries are built
  with.** Every other CI job uses it too. With the default `GOTOOLCHAIN=auto`,
  the go command downloads it when your local Go is older.
  - Keep it on the newest patch of a supported Go release, because Go patch
    releases carry security fixes. The weekly vulnerability scan (§1.5) fails
    when a newer patch is out.
  - Raise it with `go mod edit -toolchain=go1.X.Y`.
  - The performance gate builds each side with its own toolchain, so the pull
    request shows what the new Go does to performance.

If you use a version manager (`gvm`, `asdf`, `mise`), point it at the
`toolchain` line.

You will also need:

- **Git 2.40+** (the storage engine talks to a real Git repo on disk).
- **GNU Make** (for the convenience targets in the `Makefile`).
- **SQLite 3** (libsqlite is bundled by the CGO build; only required at
  runtime for the sidecar index).
- A C toolchain (`gcc` or `clang`) if you build the shared-library target
  via `make build-core-shared`.

### 1.2 Building

```bash
# CLI binary in ./bin/ledgerdb
make build

# Optional: build the C-shared core library used by foreign SDKs
make build-core-shared
```

`make install` will copy the CLI into `$PREFIX/bin` (defaults to the first
writable directory on `PATH`). Override with `make install PREFIX=/usr/local`.

### 1.3 Running the test suite

```bash
# Unit + package tests
go test ./...

# Race-checked run (slower; required before sending PRs touching concurrency)
go test -race ./...

# Static analysis and lint
go vet ./...
golangci-lint run
```

Integration scripts and end-to-end fixtures live under `tests/`. They drive
the CLI against ephemeral bare repositories and assert on the resulting Git
state. Run them with the helpers documented in `tests/README.md` (if present)
or by invoking the individual shell scripts directly.

When you add a new feature, please include both:

1. A focused unit test next to the package under change.
2. Where the surface is user-visible (CLI flag, SDK method, on-disk format),
   an integration test under `tests/` that exercises the full path.

### 1.4 Performance gate

LedgerDB must not get slower. Every pull request that changes Go code runs
the **performance gate** (`.github/workflows/bench.yml`, job
`performance gate`). It builds the pull request and its base, runs the
benchmarks listed in [`bench/gate.conf`](bench/gate.conf) on both, in
interleaved rounds on one runner, and fails when the pull request is
confidently worse than its base by more than:

- 10% in time (`sec/op`, and latency metrics such as `p50-ms`);
- 10% in allocations or another per-op counter (`B/op`, `allocs/op`,
  `blobs-read/op`, `peak-rss-B/op` of the CLI processes);
- 5% in the geometric mean of `sec/op` over all the benchmarks.

"Confidently" means a one-sided Mann-Whitney U test of the pull request
against the base grown by the limit, at p < 0.05. A significant slowdown whose
median lands past the limit without that confidence is shown in the report but
does not fail the job. A benchmark that reports the median latency of its
operations (`p50-ms`) is judged on it instead of its mean (`sec/op`): on a
shared runner a few writes stalled behind the disk swing the mean of a write
benchmark by tens of percent, not its median. Tail percentiles (`p90-ms`) are
recorded in the raw results but not judged.

Run it before you push. It compares your working tree, uncommitted changes
included, with the base you name, and prints the same report:

```bash
scripts/bench-gate.sh origin/main          # 8 rounds per side
scripts/bench-gate.sh -n 6 origin/main     # the minimum: quicker, less robust to noise
```

If a change makes LedgerDB slower on purpose, for example to give a stronger
guarantee, explain the trade-off in the description with the numbers. A
maintainer who agrees adds the `perf-regression-accepted` label and re-runs
the job. Every night the `drift` job compares `main` with the latest release
with the same thresholds, so slowdowns that each stay under them cannot add up
between releases.

To add a benchmark to the gate, list it in `bench/gate.conf`. It must do the
same work in every round and on both sides: build expensive fixtures once per
process (see `sharedRepo` in `bench/bench_test.go`, and `packedFixture`, which
it is built on and which packs a fixture into the same packs on both sides),
pin the iteration count (for example `200x`) when an operation gets slower as
writes accumulate, and report `p50-ms` (see `latency` in the same file) when
it writes to disk. The gate does not pass `-benchmem`: a benchmark that runs
LedgerDB in its own process calls `b.ReportAllocs()`, so that its allocations
are compared; one that starts `ledgerdb` as another process reports the peak
memory of that process instead (`peak-rss-B/op`).

Each side is built with the Go named by the `toolchain` line of its own
`go.mod`, as its release binaries would be. A pull request that raises the
toolchain is therefore measured like any other change. To compare code alone
on a machine without network access, pass `--local-toolchain`.

### 1.5 Dependencies and security scans

**Dependabot** (`.github/dependabot.yml`) proposes updates on this schedule:

- the Go modules, weekly: the main module, `tools/benchgate`, and
  `tools/release`, which pins the SBOM generator the release build runs as a
  tool directive (go marks it `// indirect`, so its entry allows indirect
  requirements too);
- the actions the workflows use, monthly;
- the TypeScript SDK's dev dependencies, monthly.

Minor and patch updates of an ecosystem come as one grouped pull request.
Major updates come one per pull request. An update is proposed only 7 days
after its release.

Review these pull requests like any other. CI, `minimum Go` and the
performance gate must pass, and you must read the release notes of a major
update before merging it. Third-party actions are pinned to a commit SHA, with
the version in a comment. Dependabot updates both.

**The weekly vulnerability scan** (`.github/workflows/vulnerabilities.yml`)
runs every Monday:

- it runs govulncheck over `main`;
- it runs govulncheck over the six binaries of the latest release;
- it checks that the `toolchain` line of `go.mod` is the newest patch of a
  supported Go release.

When the scan fails, it opens the issue "Weekly vulnerability scan failed",
which says what to do. A later scan that passes closes it. A vulnerability
found in the release binaries needs a patch release to reach users.

---

## 2. Project layout

A short tour of the directories you are most likely to touch:

- `cmd/ledgerdb/main.go` — CLI entry point.
- `internal/cli/` — Cobra command definitions and flag wiring.
- `internal/app/` — application services orchestrating use cases.
- `internal/domain/` — pure domain types (documents, transactions, refs).
- `internal/infra/` — Git, SQLite, filesystem, and TxV3 protobuf adapters.
- `pkg/ledgerdbsdk/` — public Go SDK; treat this as the **stable** surface.

Design and reference documentation lives in the project wiki at
[github.com/osvaldoandrade/ledgerdb/wiki](https://github.com/osvaldoandrade/ledgerdb/wiki),
not in this repository. Anything under `internal/` is private and may change
without notice. Anything under `pkg/` follows the stability policy on the
[v1.0 Contract](https://github.com/osvaldoandrade/ledgerdb/wiki/Stability-V1)
wiki page.

---

## 3. Pull request guidelines

### 3.1 Keep PRs small and focused

We strongly prefer **small, single-purpose PRs**. A good rule of thumb: if you
cannot summarise the change in one sentence without the word "and", split it.

- One logical change per PR.
- Refactors that move code around should land separately from behaviour
  changes, so reviewers can verify each diff is a pure rename or a pure
  rewrite.
- Drive-by formatting fixes should be in their own commit (or PR) so the
  substantive diff stays reviewable.

### 3.2 Link an issue

Every PR should link the issue it resolves using GitHub's auto-close syntax:

```
Closes #123
```

If a PR closes multiple issues, list each one (`Closes #123, closes #124`).
For work-in-progress that does not yet close an issue, use `Refs #N`.

### 3.3 Description

Use the PR template (`.github/PULL_REQUEST_TEMPLATE.md`). At minimum your
description must contain:

- **Summary** — 1–3 bullets explaining the *why*.
- **Test plan** — the commands you ran, plus any manual verification.
- **Linked issue** — `Closes #N`.
- **Checklist** — confirm tests pass and docs are updated.

### 3.4 Review and merge

- All PRs are squash-merged so the main branch keeps a linear history.
- The squash commit message should still follow conventional commits (see
  below); GitHub will use the PR title by default, so write the title
  accordingly.
- Maintainers may push small follow-up edits before merging; if you would
  rather they not, say so in the PR description.

---

## 4. Commit conventions

LedgerDB uses [Conventional Commits](https://www.conventionalcommits.org/).
The accepted **types** are:

| Type       | When to use it                                                            |
|------------|---------------------------------------------------------------------------|
| `feat`     | A user-visible feature (new flag, new SDK method, new command).           |
| `fix`      | A bug fix that changes runtime behaviour.                                 |
| `docs`     | Documentation-only changes, including this file.                          |
| `test`     | Adding or refactoring tests with no production code change.               |
| `perf`     | Performance improvements with no behavioural change.                      |
| `refactor` | Internal restructuring with no behavioural or API change.                 |
| `chore`    | Build, dependency, or repo-maintenance tasks.                             |
| `ci`       | Changes to GitHub Actions workflows or other CI plumbing.                 |

Format:

```
<type>(<optional-scope>): <imperative summary, ~72 chars>

<body explaining motivation, context, and any non-obvious choices>

Closes #N
```

Breaking changes must include a `BREAKING CHANGE:` footer describing the
migration. Since v1.0.0 a change that breaks a frozen surface ships only in
a major release; see the
[v1.0 Contract](https://github.com/osvaldoandrade/ledgerdb/wiki/Stability-V1)
wiki page for the full policy.

Examples:

```
feat(cli): add --jitter flag to index watch
fix(infra/git): retry CAS on stale ref instead of erroring
docs: clarify state-mode indexing in README
```

---

## 5. Branch naming

Work branches should be prefixed by their kind:

- `feature/<short-slug>` — new functionality.
- `fix/<short-slug>` — bug fixes.
- `chore/<short-slug>` — build, CI, dependency, or other repo-maintenance work.

Documentation lives in the project wiki (a separate git repo,
`ledgerdb.wiki.git`), not in this repository, so there is no
`docs/<slug>` branch convention here.

Keep slugs lowercase with hyphens, and short (≤ 5 words). Example:
`feature/index-watch-jitter`.

The `main` branch is protected. Pushes go through pull requests.

---

## 6. Sign-off (DCO)

By contributing to LedgerDB you certify the
[Developer Certificate of Origin](https://developercertificate.org/). Add a
`Signed-off-by` line to each commit using `git commit -s`. The trailer must
match the author and use a real name:

```
Signed-off-by: Jane Doe <jane@example.com>
```

PRs missing DCO sign-off will be flagged by CI and cannot be merged until the
trailer is added (rebase + `git commit --amend -s`, or
`git rebase --signoff main`).

---

## 7. Getting help

- Open a GitHub Discussion for questions, design conversations, or "is this
  the right approach?" sanity checks.
- File an issue with the appropriate template for bugs, feature requests,
  epics, or scoped tasks.
- For security issues, **do not** open a public issue — follow
  `SECURITY.md`.

We aim to acknowledge new issues and PRs within a few business days. Thank
you for helping make LedgerDB better.

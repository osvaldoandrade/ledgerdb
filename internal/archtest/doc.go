// Package archtest holds the architecture test of the module: it reads the
// production files of every first-party package and fails on any import, or
// any call the rules name, that breaks the layering of the module.
//
// The layering is a set of rings whose dependencies point inwards:
//
//	domain ← use cases ← adapters ← composition roots
//
// internal/domain is the domain; internal/app/* are the use cases;
// internal/infra/* and internal/platform are driven adapters; internal/cli is
// the driving adapter; internal/wire (with internal/wire/core),
// pkg/ledgerdb, pkg/ledgerdbsdk and cmd/ledgerdb are composition roots.
// internal/buildinfo and internal/thirdparty are leaves that import nothing
// of the module. internal/testutil holds helpers that only tests import, and
// no package of a ring may import it. Tools, benchmarks and examples stay
// outside the layering. A package belongs to the ring of the longest
// directory of the table that holds it, matched on whole path elements.
//
// The rules:
//
//   - The domain imports only the standard library, and none of its packages
//     that do I/O.
//   - A use case imports only the domain, other use cases and the standard
//     library without its I/O packages: it does I/O through its ports.
//   - Neither the domain nor a use case names a standard function that does
//     I/O from a package that is otherwise pure: no filepath.Abs, Glob, Walk
//     or WalkDir (a repository path is resolved by the driver, once), no
//     time.Now, Since or Until (the clock is a port), and no time.Sleep,
//     After, AfterFunc, Tick, NewTimer or NewTicker, nor an import of
//     math/rand (waiting and jitter are a port, chain.Sleeper). The one
//     file that holds the timer of that port is allowed by name, with the
//     reason.
//   - An adapter imports neither the CLI nor a composition root.
//   - The CLI imports the domain, the use cases, internal/buildinfo (the
//     only leaf it may import), and cobra and pflag among the modules; it
//     names no adapter (its logger comes from the composition root) and
//     opens no database.
//   - Composition roots import each other only along the edges of the CLI
//     entry (pkg/ledgerdb → internal/wire → internal/wire/core, cmd/ledgerdb
//     → pkg/ledgerdb) and of the SDK (pkg/ledgerdbsdk → internal/wire/core);
//     only internal/wire and pkg/ledgerdb import the CLI; and nothing the SDK
//     reaches, however deep, links cobra, pflag or Prometheus: a program that
//     embeds the SDK must carry neither the CLI's framework nor collectors
//     that register themselves at start-up. A root imports any use case and
//     any adapter: the SDK names the git store and the SQLite sidecar itself.
//   - A leaf imports nothing of the module.
//
// The package has no code of its own: its only file besides this one is the
// test, which also checks each rule on cases whose verdict is known.
//
// Concurrency: the tests only read files and share no state.
// Why a test and not a linter rule: the module's linter configuration has no
// import rules, and a test runs in every CI job and in every `go test ./...`
// without extra tools, so the layering cannot erode unnoticed.
package archtest

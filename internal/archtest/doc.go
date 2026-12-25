// Package archtest holds the architecture test of the module: it reads the
// imports of every first-party package and fails on any import that breaks
// the layering described in docs/refactor/PLAN.md, section 4.
//
// The rule it enforces is that dependencies point inwards:
//
//	domain ← use cases ← adapters ← composition roots
//
// internal/domain is the domain; internal/app/* are the use cases;
// internal/infra/* and internal/platform are driven adapters; internal/cli is
// the driving adapter; internal/wire (with internal/wire/core),
// pkg/ledgerdb, pkg/ledgerdbsdk and cmd/ledgerdb are composition roots.
// internal/buildinfo and internal/thirdparty import nothing of the module.
// internal/testutil holds helpers that only tests import, and no package of
// a ring may import it. Tools, benchmarks and examples stay outside the
// layering. The package has no code of its own: its only file besides this
// one is the test, which also checks each rule on imports whose verdict is
// known.
//
// Concurrency: the tests only read files and share no state.
// Why a test and not a linter rule: the module's linter configuration has no
// import rules, and a test runs in every CI job and in every `go test ./...`
// without extra tools, so the layering cannot erode unnoticed.
package archtest

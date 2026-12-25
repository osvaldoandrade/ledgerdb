// Package scale holds the LedgerDB scale harness. It generates repositories
// with the write profile measured on a real production team workspace
// (2026-11/12: ~1,065 commits/day, ~16.7 git objects per commit, p50 payload
// 0.7 KB, p99 815 KB, hot "run" documents rewritten up to 400 times) and
// measures how latency and memory evolve with the age of the database.
//
// The harness only builds with the `scale` tag:
//
//	go test -tags scale -run TestScale -timeout 60m -v ./bench/scale/
//
// Without the tag the package holds only this file, so `go test ./...` leaves
// the harness out; the nightly workflow runs it on the month profile
// (.github/workflows/bench.yml, job scale).
//
// See README.md in this directory for profiles, budgets and outputs.
package scale

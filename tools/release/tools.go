//go:build tools

// Package tools pins the programs the release builds from this module: the
// blank import makes each one a direct requirement of go.mod, so go.sum
// verifies its code and Dependabot updates it. scripts/release-build.sh,
// which release.yml and the release build of CI run, builds them inside this
// module with `go build <import path>`.
//
// Invariants: every program the release builds from this module has a blank
// import here; adding one takes `go mod tidy`, whose result CI checks. The
// package holds no code, so nothing in it can fail or run concurrently.
// Why the build tag: the import of a command ("a program, not an importable
// package") does not compile, so the tag keeps the file out of every build,
// vet and test run, while `go mod tidy`, which reads the files of every tag
// but ignore, still keeps the requirement. Why a module of its own: the
// release tools and their dependencies stay out of the requirements of the
// main module, which are LedgerDB's.
package tools

import (
	// cyclonedx-gomod writes the CycloneDX SBOM of each release binary.
	_ "github.com/CycloneDX/cyclonedx-gomod/cmd/cyclonedx-gomod"
)

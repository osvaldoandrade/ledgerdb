// Package buildinfo reports the version, commit and build date of the
// running binary, for `ledgerdb version`, the root command's --version and
// the backups LedgerDB writes.
//
// Release builds set the variables with:
//
//	-ldflags "-X github.com/osvaldoandrade/ledgerdb/internal/buildinfo.Version=v0.3.0 \
//	          -X github.com/osvaldoandrade/ledgerdb/internal/buildinfo.Commit=<sha> \
//	          -X github.com/osvaldoandrade/ledgerdb/internal/buildinfo.Date=<rfc3339>"
//
// Builds without ldflags (go install, go run, tests) fall back to the module
// and VCS information recorded by the Go toolchain.
//
// Invariants: the package path and the names Version, Commit and Date are
// what the Makefile, install.sh and scripts/release-build.sh pass to -X. The
// linker silently ignores a -X for a symbol that does not exist, so renaming
// or moving one would still build, and every release would report "dev".
// Concurrency: the variables are set before the program starts and only
// read afterwards, and the toolchain's record is parsed once under
// sync.OnceValue, so everything here is safe from any goroutine.
// Why package variables: -X sets nothing else. They are written at link time
// (and by tests), never while the program runs.
package buildinfo

import (
	"cmp"
	"runtime/debug"
	"sync"
)

// The values a release build sets with -X. The empty string means "not set"
// and lets Get fall back, so they must stay string variables declared
// without any other initial value.
var (
	// Version is the release version (for example "v0.3.0").
	Version = ""
	// Commit is the source revision the binary was built from.
	Commit = ""
	// Date is the build timestamp in RFC 3339.
	Date = ""
)

// Info is the resolved build metadata.
//
// Invariants: Version is never empty once Get returned it; Commit and Date
// may be. The JSON tags name the keys `ledgerdb version --json` prints,
// though the CLI encodes a value of its own.
// Concurrency: a plain value; every copy is independent.
type Info struct {
	Version string `json:"version"`
	Commit  string `json:"commit,omitempty"`
	Date    string `json:"date,omitempty"`
}

// Get returns the best known build metadata, field by field: the value the
// linker set; else, for the version, the main module's version unless it is
// "(devel)", and for the commit and the date the vcs.revision and vcs.time
// the toolchain recorded; else "dev" for the version and "" for the others.
//
// Guarantees: a linker value is returned as it is, not trimmed or checked,
// "(devel)" included; only "" means "not set". The variables are read on
// every call, so a test that sets them sees its values.
// Concurrency: safe from any goroutine.
// Why field by field: a build that sets only the version with -X keeps the
// commit and the date the toolchain recorded.
//
// Time: O(s) on the first call of the process, which parses the toolchain's
// record (see toolchain), O(1) afterwards | Space: O(s), once, where s is
// the size of that record.
func Get() Info {
	recorded := toolchain()
	return Info{
		Version: cmp.Or(Version, recorded.Version),
		Commit:  cmp.Or(Commit, recorded.Commit),
		Date:    cmp.Or(Date, recorded.Date),
	}
}

// toolchain returns what the Go toolchain recorded in the binary, in the
// form Get falls back to: the main module's version, unless it is empty or
// "(devel)", else "dev"; the first vcs.revision and the first vcs.time
// setting, or "" for each.
//
// Why a package-level value computed once: debug.ReadBuildInfo parses the
// whole record on every call (95 allocations, 6.8 KB and 5 to 10 µs in a
// release binary, which lists 40 modules), and the CLI asks for the version
// for every command tree it builds, which serve and the REPL do once per
// request. The record is written at link time and never changes, so one
// parse serves the whole process, and it happens on first use, so a program
// that never asks pays nothing.
// Concurrency: sync.OnceValue makes the first caller parse while any other
// waits; later calls only read the result.
//
// Time: O(s) | Space: O(s), on the first call only, where s is the size of
// the record.
var toolchain = sync.OnceValue(func() Info {
	info := Info{Version: "dev"}
	build, ok := debug.ReadBuildInfo()
	if !ok {
		return info
	}
	if v := build.Main.Version; v != "" && v != "(devel)" {
		info.Version = v
	}
	for _, setting := range build.Settings {
		switch {
		case setting.Key == "vcs.revision" && info.Commit == "":
			info.Commit = setting.Value
		case setting.Key == "vcs.time" && info.Date == "":
			info.Date = setting.Value
		}
	}
	return info
})

// ResolvedVersion returns the version Get resolves, the string the CLI
// prints for --version and a backup records as the version that made it.
//
// Concurrency: safe from any goroutine.
//
// Time: O(1), and O(s) on the first call | Space: O(1), as Get.
func ResolvedVersion() string {
	return Get().Version
}

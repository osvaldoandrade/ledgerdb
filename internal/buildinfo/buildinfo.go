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
// read afterwards, so everything here is safe from any goroutine.
// Why package variables: -X sets nothing else. They are written at link time
// (and by tests), never while the program runs.
package buildinfo

import "runtime/debug"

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
// "(devel)" included; only "" means "not set".
// Concurrency: safe from any goroutine.
// Why field by field: a build that sets only the version with -X keeps the
// commit and the date the toolchain recorded.
//
// Time: O(s) | Space: O(s), where s is the size of the build information
// embedded in the binary, which debug.ReadBuildInfo parses on every call.
func Get() Info {
	info := Info{Version: Version, Commit: Commit, Date: Date}
	if bi, ok := debug.ReadBuildInfo(); ok {
		if v := bi.Main.Version; info.Version == "" && v != "" && v != "(devel)" {
			info.Version = v
		}
		for _, setting := range bi.Settings {
			switch {
			case setting.Key == "vcs.revision" && info.Commit == "":
				info.Commit = setting.Value
			case setting.Key == "vcs.time" && info.Date == "":
				info.Date = setting.Value
			}
		}
	}
	if info.Version == "" {
		info.Version = "dev"
	}
	return info
}

// ResolvedVersion returns the version Get resolves, the string the CLI
// prints for --version and a backup records as the version that made it.
//
// Concurrency: safe from any goroutine.
//
// Time: O(s) | Space: O(s), as Get.
func ResolvedVersion() string {
	return Get().Version
}

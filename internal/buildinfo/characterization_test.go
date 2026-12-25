package buildinfo

import (
	"reflect"
	"runtime/debug"
	"testing"
)

// setLinkerValues gives the three package variables the values a release
// build would set with -ldflags -X, and puts the previous ones back when the
// test ends. The variables belong to the whole test binary, so a test that
// calls it must not run in parallel with another that reads them.
func setLinkerValues(t *testing.T, version, commit, date string) {
	t.Helper()
	prevVersion, prevCommit, prevDate := Version, Commit, Date
	t.Cleanup(func() { Version, Commit, Date = prevVersion, prevCommit, prevDate })
	Version, Commit, Date = version, commit, date
}

// toolchainInfo is what the Go toolchain recorded in this test binary, in the
// form Get falls back to: the version of the main module unless it is empty
// or "(devel)", and the vcs.revision and vcs.time settings. A plain `go test`
// records none of them, so the result is {Version: "dev"}; a binary built
// with -buildvcs=true carries all three. It reads the toolchain's record
// itself, not through Get, so the expected values of the tests do not come
// from the code under test.
//
// Time: O(s) | Space: O(s), where s is the size of the build information
// embedded in the binary, which debug.ReadBuildInfo parses on every call.
func toolchainInfo() Info {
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
}

// TestLinkerSymbols pins the names the release build writes to: three string
// variables called Version, Commit and Date in the package
// github.com/osvaldoandrade/ledgerdb/internal/buildinfo. The Makefile,
// install.sh and scripts/release-build.sh pass exactly these names to the
// linker with -X, and the linker ignores a -X for a symbol that does not
// exist, without any error. A refactor that renamed a variable, turned it
// into a constant or another type, or moved the package would therefore still
// build, and every release would report the version "dev". setLinkerValues
// assigns strings to the three names, so this file compiles only while they
// are string variables; the test checks that each feeds its own field of Get
// and compares the package path with the one the build scripts use.
func TestLinkerSymbols(t *testing.T) {
	setLinkerValues(t, "the version", "the commit", "the date")
	if got, want := Get(), (Info{Version: "the version", Commit: "the commit", Date: "the date"}); got != want {
		t.Fatalf("Get() = %+v, want %+v", got, want)
	}

	const want = "github.com/osvaldoandrade/ledgerdb/internal/buildinfo"
	if got := reflect.TypeOf(Info{}).PkgPath(); got != want {
		t.Fatalf("package path = %q, want %q: the -X flags of the release build name this path", got, want)
	}
}

// TestLinkerVariablesAreEmptyByDefault pins the value the three variables
// have in a build without -ldflags: the empty string, which is what "not set"
// means to Get. A refactor that gave one a placeholder ("dev", "unknown",
// "v0.0.0") in its declaration would switch the fallback off: `go install`
// builds would print the placeholder instead of the module version the
// toolchain recorded. The test is skipped for a binary that was itself built
// with -ldflags.
func TestLinkerVariablesAreEmptyByDefault(t *testing.T) {
	if build, ok := debug.ReadBuildInfo(); ok {
		for _, setting := range build.Settings {
			if setting.Key == "-ldflags" && setting.Value != "" {
				t.Skipf("this test binary was built with -ldflags %s", setting.Value)
			}
		}
	}
	if Version != "" || Commit != "" || Date != "" {
		t.Fatalf("Version, Commit, Date = %q, %q, %q; want all empty without -ldflags", Version, Commit, Date)
	}
}

// TestGetReturnsTheLinkerValues pins the first source of build information:
// when the release build set all three variables, Get returns exactly them,
// whatever the toolchain recorded, and ResolvedVersion is the version. This
// is what `ledgerdb version` and `ledgerdb --version` print and what a backup
// records as the version that made it. A refactor that preferred the
// toolchain's module version (a pseudo-version such as v0.3.3-0.2026...+dirty)
// over the linker value would change all three.
func TestGetReturnsTheLinkerValues(t *testing.T) {
	setLinkerValues(t, "v9.9.9", "0123456789abcdef0123456789abcdef01234567", "2026-01-02T03:04:05Z")

	want := Info{Version: "v9.9.9", Commit: "0123456789abcdef0123456789abcdef01234567", Date: "2026-01-02T03:04:05Z"}
	if got := Get(); got != want {
		t.Fatalf("Get() = %+v, want %+v", got, want)
	}
	if got := ResolvedVersion(); got != "v9.9.9" {
		t.Fatalf("ResolvedVersion() = %q, want %q", got, "v9.9.9")
	}
}

// TestGetUsesLinkerValuesAsTheyAre pins that a value set by the linker is
// taken as it is: it is not trimmed and not checked, and the "(devel)" that
// Get filters out of the toolchain's module version is kept when it comes
// from the linker. Only the empty string means "not set". A refactor that
// normalised the values (a missing "v", white space, "(devel)" as unknown)
// would print another version than the one the release was built with.
func TestGetUsesLinkerValuesAsTheyAre(t *testing.T) {
	for _, version := range []string{"1.2.3", " v1.2.3 ", "(devel)", "dev", "v1.2.3-rc.1+build.5", "not a version"} {
		setLinkerValues(t, version, " abc ", "yesterday")
		want := Info{Version: version, Commit: " abc ", Date: "yesterday"}
		if got := Get(); got != want {
			t.Errorf("Get() = %+v, want %+v", got, want)
		}
		if got := ResolvedVersion(); got != version {
			t.Errorf("ResolvedVersion() = %q, want %q", got, version)
		}
	}
}

// TestGetFallsBackFieldByField pins that each of the three values falls back
// on its own: a variable the linker left empty takes what the toolchain
// recorded (see toolchainInfo), and the ones it set stay. A refactor that
// treated the three as one unit (all from the linker or all from the
// toolchain) would lose the commit and the date the toolchain recorded for a
// build that sets only the version with -X.
func TestGetFallsBackFieldByField(t *testing.T) {
	fallback := toolchainInfo()
	tests := []struct {
		name                  string
		version, commit, date string
		want                  Info
	}{
		{"nothing set", "", "", "", fallback},
		{"only the version", "v1.2.3", "", "", Info{Version: "v1.2.3", Commit: fallback.Commit, Date: fallback.Date}},
		{"only the commit", "", "abc123", "", Info{Version: fallback.Version, Commit: "abc123", Date: fallback.Date}},
		{"only the date", "", "", "2026-01-02T03:04:05Z", Info{Version: fallback.Version, Commit: fallback.Commit, Date: "2026-01-02T03:04:05Z"}},
		{"version and date", "v1.2.3", "", "2026-01-02T03:04:05Z", Info{Version: "v1.2.3", Commit: fallback.Commit, Date: "2026-01-02T03:04:05Z"}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			setLinkerValues(t, tc.version, tc.commit, tc.date)
			if got := Get(); got != tc.want {
				t.Fatalf("Get() = %+v, want %+v", got, tc.want)
			}
			if got := ResolvedVersion(); got != tc.want.Version {
				t.Fatalf("ResolvedVersion() = %q, want %q", got, tc.want.Version)
			}
		})
	}
}

// TestGetWithoutBuildInformationIsDev pins the last fallback: with nothing
// from the linker and nothing usable from the toolchain, the version is "dev"
// and the commit and the date are empty. That is the state of a binary made
// by `go build` outside a git checkout, of `go run` and of a test binary, and
// "dev" is what the CLI prints and what backups record there. A refactor that
// returned "" or "(devel)" or "unknown" instead would change that output. The
// test needs a binary without toolchain information and is skipped for one
// built with -buildvcs=true.
func TestGetWithoutBuildInformationIsDev(t *testing.T) {
	if fallback := toolchainInfo(); fallback != (Info{Version: "dev"}) {
		t.Skipf("this test binary carries toolchain build information: %+v", fallback)
	}
	setLinkerValues(t, "", "", "")

	if got, want := Get(), (Info{Version: "dev"}); got != want {
		t.Fatalf("Get() = %+v, want %+v", got, want)
	}
	if got := ResolvedVersion(); got != "dev" {
		t.Fatalf("ResolvedVersion() = %q, want %q", got, "dev")
	}
}

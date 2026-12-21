// Package buildinfo exposes version metadata injected at link time.
//
// Release builds set the variables with:
//
//	-ldflags "-X github.com/osvaldoandrade/ledgerdb/internal/buildinfo.Version=v0.3.0 \
//	          -X github.com/osvaldoandrade/ledgerdb/internal/buildinfo.Commit=<sha> \
//	          -X github.com/osvaldoandrade/ledgerdb/internal/buildinfo.Date=<rfc3339>"
//
// Builds without ldflags (go install, go run, tests) fall back to the module
// and VCS information recorded by the Go toolchain.
package buildinfo

import "runtime/debug"

var (
	// Version is the release version (for example "v0.3.0").
	Version = ""
	// Commit is the source revision the binary was built from.
	Commit = ""
	// Date is the build timestamp in RFC 3339.
	Date = ""
)

// Info is the resolved build metadata.
type Info struct {
	Version string `json:"version"`
	Commit  string `json:"commit,omitempty"`
	Date    string `json:"date,omitempty"`
}

// Get returns the best known build metadata: linker-injected values first,
// then the module version and VCS settings embedded by the toolchain, then
// "dev".
func Get() Info {
	info := Info{Version: Version, Commit: Commit, Date: Date}
	if bi, ok := debug.ReadBuildInfo(); ok {
		if info.Version == "" {
			if v := bi.Main.Version; v != "" && v != "(devel)" {
				info.Version = v
			}
		}
		for _, setting := range bi.Settings {
			switch setting.Key {
			case "vcs.revision":
				if info.Commit == "" {
					info.Commit = setting.Value
				}
			case "vcs.time":
				if info.Date == "" {
					info.Date = setting.Value
				}
			}
		}
	}
	if info.Version == "" {
		info.Version = "dev"
	}
	return info
}

// ResolvedVersion returns Get().Version.
func ResolvedVersion() string {
	return Get().Version
}

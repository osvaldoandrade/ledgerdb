package buildinfo

import "testing"

// TestGetParsesTheRecordOnce checks that Get allocates nothing once it has
// run, whatever the linker set: the record the toolchain embeds in the
// binary is parsed on the first call and not again for every command tree
// the CLI builds, which serve and the REPL do once per request. Get used to
// parse it on every call, 95 allocations in a release binary (review C36).
func TestGetParsesTheRecordOnce(t *testing.T) {
	_ = Get()
	for _, values := range [][3]string{{"", "", ""}, {"v1.2.3", "abc", "2026-01-02T03:04:05Z"}} {
		setLinkerValues(t, values[0], values[1], values[2])
		if allocs := testing.AllocsPerRun(100, func() { _ = Get() }); allocs != 0 {
			t.Fatalf("Get allocates %v times a call with the linker values %q: the record is parsed again", allocs, values)
		}
	}
}

// BenchmarkGet times Get, which the CLI calls for every command tree it
// builds.
func BenchmarkGet(b *testing.B) {
	b.ReportAllocs()
	for b.Loop() {
		_ = Get()
	}
}

package domain

import "testing"

// TestIsStreamDir pins the level rule of the stream-directory predicate:
// an entry right under documents/ or state/ is a collection whatever its
// name (a collection may be called DOC_orders), and below a collection an
// entry is a document directory exactly when its name starts with DOC_, in
// the flat layout (depth 1) and in the sharded one (depth 3) alike.
func TestIsStreamDir(t *testing.T) {
	t.Parallel()
	const stream = StreamDirPrefix + "be55374ba23a975a16855823efbf8320217c20bb5290057b7b8d6590c1479da3"
	cases := []struct {
		name  string
		depth int
		want  bool
	}{
		{"DOC_orders", 0, false}, // a collection of that name
		{stream, 0, false},       // even the whole form names a collection there
		{"users", 0, false},
		{stream, 1, true},       // flat layout
		{"DOC_orders", 1, true}, // the prefix decides, not the 64 digits
		{"be", 1, false},        // a fan-out directory of the sharded layout
		{"55", 2, false},
		{stream, 3, true}, // sharded layout
		{"doc_lower", 1, false},
		{"DOC", 1, false},
		{"", 1, false},
		{stream, -1, false},
	}
	for _, tc := range cases {
		if got := IsStreamDir(tc.name, tc.depth); got != tc.want {
			t.Errorf("IsStreamDir(%q, %d) = %v, want %v", tc.name, tc.depth, got, tc.want)
		}
	}
}

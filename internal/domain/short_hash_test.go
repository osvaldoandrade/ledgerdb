package domain

import "testing"

// TestShortHash checks the abbreviation at its boundary: a hash longer than
// ShortHashLen is cut to its first twelve characters, one of exactly twelve
// or fewer stays whole, and the empty hash stays empty.
func TestShortHash(t *testing.T) {
	if ShortHashLen != 12 {
		t.Fatalf("ShortHashLen = %d, want 12: messages print twelve characters of a commit", ShortHashLen)
	}
	cases := []struct{ hash, want string }{
		{"0123456789abcdef0123456789abcdef01234567", "0123456789ab"},
		{"0123456789abc", "0123456789ab"},
		{"0123456789ab", "0123456789ab"},
		{"0123456789a", "0123456789a"},
		{"a", "a"},
		{"", ""},
	}
	for _, tc := range cases {
		if got := ShortHash(tc.hash); got != tc.want {
			t.Errorf("ShortHash(%q) = %q, want %q", tc.hash, got, tc.want)
		}
	}
}

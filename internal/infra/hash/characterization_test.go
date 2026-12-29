package hash

import (
	"bytes"
	"encoding/hex"
	"testing"
)

// TestSHA256SumHexKnownVectors pins the hasher of the hash chain: SumHex is
// the SHA-256 of the bytes as 64 lower-case hex digits, with nothing added
// before or after and a nil slice hashed like an empty one. The digests are
// the published test vectors of SHA-256 (FIPS 180-4 and the usual examples)
// and were checked with shasum, not with this code. The last vector is a
// stored transaction: the digest of its TxV3 bytes is its hash, which the
// next transaction of the document carries as its parent hash. A refactor
// that changed the algorithm, the case or the length of the text, or mixed
// anything else into the digest would break the chain of every document
// already written.
func TestSHA256SumHexKnownVectors(t *testing.T) {
	storedPut, err := hex.DecodeString("0a1a30314a42583751385a4a35563651304539593357324b344d314e10959ad7aa9fca9cc3181a0575736572732206757365725f3128014a02763132147b226e616d65223a22416461222c226e223a317d")
	if err != nil {
		t.Fatalf("decode the stored transaction: %v", err)
	}
	tests := []struct {
		name string
		data []byte
		want string
	}{
		{"nil", nil, "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"},
		{"empty", []byte{}, "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"},
		{"abc", []byte("abc"), "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"},
		{"two blocks", []byte("abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq"), "248d6a61d20638b8e5c026930c3e6039a33ce45964ff2167f6ecedd419db06c1"},
		{"a sentence", []byte("The quick brown fox jumps over the lazy dog"), "d7a8fbb307d7809469ca9abcb0082e4f8d5651e46d3cdb762d02d0bf37c9e592"},
		{"a million times a", bytes.Repeat([]byte("a"), 1000000), "cdc76e5c9914fb9281a1c7e284d73e67f1809a48a497200e046d39ccc7112cd0"},
		{"one zero byte", []byte{0x00}, "6e340b9cffb37a989ca544e6bb780a2c78901d3fb33738768511a30617afa01d"},
		{"bytes that are not text", []byte{0x00, 0xff, 0x80}, "f742b965f156c10374bc23aea96e3a8aff8facd6fc079defeaa30219ad86f211"},
		{"UTF-8 text", []byte("caf\u00e9"), "850f7dc43910ff890f8879c0ed26fe697c93a067ad93a7d50f466a7028a9bf4e"},
		{"a line break is hashed", []byte("hello\n"), "5891b5b522d5df086d0ff0b110fbd9d21bb4fc7163af34d08286a2e846f6be03"},
		{"a JSON document", []byte(`{"name":"Ada"}`), "88bab6d8f6dc68a877064d584cbb5b6c50e74f617ea50d81d3a53c2ee6ffbc4f"},
		{"a stored put transaction", storedPut, "6e07e3b2e1373c3a532d36ad58a298bf0452f4b3b87d31a693c73095e454c1c4"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := (SHA256{}).SumHex(tc.data); got != tc.want {
				t.Fatalf("SumHex = %s, want %s", got, tc.want)
			}
		})
	}
}

// TestSHA256SumHexIsPureAndStateless pins that the hasher keeps nothing
// between calls and leaves its input alone: the same bytes give the same
// digest whatever was hashed before, from any value of the type, and the
// input slice is unchanged afterwards. Use cases share one hasher value for a
// whole run, so a refactor that gave it a running state (a reused hash.Hash
// that is not reset, say) would make a digest depend on the calls before it.
func TestSHA256SumHexIsPureAndStateless(t *testing.T) {
	const want = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad" // SHA-256 of "abc"
	data := []byte("abc")
	var hasher SHA256

	if got := hasher.SumHex(data); got != want {
		t.Fatalf("first call = %s, want %s", got, want)
	}
	_ = hasher.SumHex([]byte("something else in between"))
	if got := hasher.SumHex(data); got != want {
		t.Fatalf("second call = %s, want %s", got, want)
	}
	if got := (SHA256{}).SumHex(data); got != want {
		t.Fatalf("another value = %s, want %s", got, want)
	}
	if string(data) != "abc" {
		t.Fatalf("SumHex changed its input to %q", data)
	}
}

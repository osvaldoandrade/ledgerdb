package domain

import (
	"crypto/sha256"
	"encoding/hex"
	"path"
	"testing"
)

// TestHDSHashMatchesSpecSeparator checks that HDSHash is the lower-case hex
// SHA-256 of collection + "/" + key, the rule of the storage format,
// computed here with crypto/sha256 rather than taken from a recorded
// vector. The hash names the directory of every document, so any other rule
// would look for every existing document in the wrong place.
func TestHDSHashMatchesSpecSeparator(t *testing.T) {
	collection := "users"
	key := "user_123"
	payload := collection + "/" + key
	sum := sha256.Sum256([]byte(payload))
	expected := hex.EncodeToString(sum[:])

	if got := HDSHash(collection, key); got != expected {
		t.Fatalf("expected hash %q, got %q", expected, got)
	}
}

// TestHDSPathBuildsExpectedLayout checks that HDSPath is the flat stream
// path, documents/<collection>/DOC_<hash>, whatever the repository's layout.
// No production code calls it, but it is exported, so its result stays.
func TestHDSPathBuildsExpectedLayout(t *testing.T) {
	collection := "users"
	key := "user_123"
	hash := HDSHash(collection, key)
	expected := path.Join("documents", collection, "DOC_"+hash)

	if got := HDSPath(collection, key); got != expected {
		t.Fatalf("expected path %q, got %q", expected, got)
	}
}

// TestStreamPathShardedLayout checks that the sharded layout puts two
// fan-out levels, the first two and the next two hex digits of the hash,
// between the collection and DOC_<hash>. Sharded repositories keep their
// documents there, and the fan-out keeps every directory of a large
// collection small (at most 256 subdirectories per level).
func TestStreamPathShardedLayout(t *testing.T) {
	collection := "users"
	key := "user_123"
	hash := HDSHash(collection, key)
	expected := path.Join("documents", collection, hash[0:2], hash[2:4], "DOC_"+hash)

	if got := StreamPath(StreamLayoutSharded, collection, key); got != expected {
		t.Fatalf("expected path %q, got %q", expected, got)
	}
}

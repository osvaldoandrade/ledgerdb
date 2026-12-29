package domain

import "testing"

// userHash is the SHA-256 of "users/user_123" in lower-case hex. Like every
// digest in this file it was computed with shasum, not with the code under
// test, so the vectors do not depend on HDSHash.
const userHash = "cef49ba32d0cf09eae479f3b42c4799051d1b731fc0ff9eb16baeb45b63d7e5a"

// TestHDSRootsAndSeparator pins the constants of hds.go: the names of the two
// top-level directories of the git tree and the separator that goes into
// every document hash. They are the format on disk, so a refactor that
// renamed one, or derived it from somewhere else, would stop finding the
// documents of every repository written before it.
func TestHDSRootsAndSeparator(t *testing.T) {
	tests := []struct{ name, got, want string }{
		{"DocumentsRoot", DocumentsRoot, "documents"},
		{"StateRoot", StateRoot, "state"},
		{"HDSSeparator", HDSSeparator, "/"},
	}
	for _, tc := range tests {
		if tc.got != tc.want {
			t.Errorf("%s = %q, want %q", tc.name, tc.got, tc.want)
		}
	}
}

// TestHDSHashFixedVectors pins the document hash: the lower-case hex SHA-256
// of collection + "/" + key, taken over the raw bytes. Nothing is trimmed,
// folded to one case or normalised (a precomposed and a decomposed "é" are
// two documents), and empty parts are hashed as they are. The hash names the
// directory of every document, so a refactor that changed the separator, the
// digest, the hex case or cleaned up its input would point every read and
// write of an existing repository at a directory that does not exist.
func TestHDSHashFixedVectors(t *testing.T) {
	tests := []struct {
		name       string
		collection string
		key        string
		want       string
	}{
		{"plain", "users", "user_123", userHash},
		{"the collection is case sensitive", "Users", "user_123", "621741919e85f3b7000ab64434484e203b91a80597ddb0e56d70d3f30ad8be21"},
		{"the key is case sensitive", "users", "USER_123", "bd4dc11b7c53b42b2f143ebe75869274e748970d7c9e3a6e5f79ee4c55c920a5"},
		{"the key is not trimmed", "users", "user_123 ", "1fbae25578a7d2e009e5cb273485d834843a718b66c3118b2105d2a39d8cd872"},
		{"space in the key", "users", "user 1", "3ddf5be8df57b6b491f922bc0a3ed13142eec0f986ac8e9d2dbca63b8bd271f5"},
		{"space in the collection", "my users", "k", "e48c1005b78f83175e7a3a67eb6d3237c23bcd3623ef7783430cbe7625028e15"},
		{"separators in the key", "orders-2024", "2024/01/0001", "237375d629e63521f84bdfad79963e89bc7c63ddf27100067e67ee47fb9bad62"},
		{"line break in the key", "users", "a\nb", "7a1c001fcaa8c05f42521fbd3a54e37607363be5d34fb97057760a49fe66c94b"},
		{"UTF-8 bytes", "caf\u00e9", "\u65e5\u672c\u8a9e", "96e28b5fbd71b58126f468d63aa444b4c33274f83fe87dce72640f7fa1d57e7d"},
		{"precomposed e acute", "users", "\u00e9", "8c9bb4bf7f7fc6e7a85c66ad2d3624662e0ac815e3e6958bd574d342d5afaca4"},
		{"decomposed e acute", "users", "e\u0301", "a6a77f6027d5cec9e3cd4a68912c8444a0042ac0a4288c9d1114dcb7ce3b5905"},
		{"empty key", "users", "", "fa30d0eaa98b0ea1386a7e04476fe9c4af57657a12c4fcb9db23de4cdac6b20f"},
		{"empty collection", "", "user_123", "f17cd24f4bf84ccc07c055ff3c42df1b10bd641f0def7ef788a32be71b76aafe"},
		{"both empty", "", "", "8a5edab282632443219e051e4ade2d1d5bbc671c781051bf1437897cbdfea0f1"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := HDSHash(tc.collection, tc.key); got != tc.want {
				t.Fatalf("HDSHash(%q, %q) = %s, want %s", tc.collection, tc.key, got, tc.want)
			}
		})
	}
}

// TestHDSHashDoesNotEscapeTheSeparator pins an edge of the hash: the parts
// are joined with "/" and nothing is escaped, so ("a/b", "c") and
// ("a", "b/c") hash the same bytes, "a/b/c". Only IsValidCollectionName,
// which rejects a "/" in a collection, keeps two documents from sharing a
// hash. A refactor that started escaping or length-prefixing the parts would
// close that gap and move every document whose key holds a "/".
func TestHDSHashDoesNotEscapeTheSeparator(t *testing.T) {
	const want = "d76a7b72669c9cec266b566bdec68efbc8d4f22d1f2689bbf0146bf0b88fdbe9" // SHA-256 of "a/b/c"
	if got := HDSHash("a/b", "c"); got != want {
		t.Errorf(`HDSHash("a/b", "c") = %s, want %s`, got, want)
	}
	if got := HDSHash("a", "b/c"); got != want {
		t.Errorf(`HDSHash("a", "b/c") = %s, want %s`, got, want)
	}
}

// TestStreamAndStatePathsForEveryLayout pins where a document lives in the
// git tree: <root>/<collection>/DOC_<hash> in the flat layout and
// <root>/<collection>/<hash[0:2]>/<hash[2:4]>/DOC_<hash> in the sharded one,
// always with "/" whatever the operating system, with HDSPath being the flat
// stream path. It also pins that a layout value that is not valid (empty,
// unknown, wrong case, untrimmed) silently gives the sharded path, the
// default, and not the flat one or an error. Note that Manifest.WithDefaults
// reads an absent layout of a version 1 manifest as flat, so a caller must
// apply the manifest defaults before it asks for a path. A refactor that
// turned the fallback into flat, or into a failure, or built the path with
// path/filepath, would change the path of every document.
func TestStreamAndStatePathsForEveryLayout(t *testing.T) {
	const (
		flatStream    = "documents/users/DOC_" + userHash
		flatState     = "state/users/DOC_" + userHash
		shardedStream = "documents/users/ce/f4/DOC_" + userHash
		shardedState  = "state/users/ce/f4/DOC_" + userHash
	)
	tests := []struct {
		name       string
		layout     StreamLayout
		wantStream string
		wantState  string
	}{
		{"flat", StreamLayoutFlat, flatStream, flatState},
		{"sharded", StreamLayoutSharded, shardedStream, shardedState},
		{"the default layout", DefaultStreamLayout, shardedStream, shardedState},
		{"empty layout", "", shardedStream, shardedState},
		{"unknown layout", "bogus", shardedStream, shardedState},
		{"flat in upper case", "FLAT", shardedStream, shardedState},
		{"flat with a space", " flat", shardedStream, shardedState},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := StreamPath(tc.layout, "users", "user_123"); got != tc.wantStream {
				t.Errorf("StreamPath(%q) = %q, want %q", tc.layout, got, tc.wantStream)
			}
			if got := StatePath(tc.layout, "users", "user_123"); got != tc.wantState {
				t.Errorf("StatePath(%q) = %q, want %q", tc.layout, got, tc.wantState)
			}
		})
	}
	if got := HDSPath("users", "user_123"); got != flatStream {
		t.Errorf("HDSPath = %q, want the flat stream path %q", got, flatStream)
	}
}

// TestDocumentKeyIsNeverAPathElement pins that only the hash of the key
// reaches the path: a key made of "..", "/" or anything else cannot choose a
// directory. A refactor that put the key, or a part of it, into the path
// would let a document key walk out of its collection.
func TestDocumentKeyIsNeverAPathElement(t *testing.T) {
	const (
		key  = "../../etc/passwd"
		hash = "584aee508a6a69868285828b5a9a2c7c0f1845665ca7a2bd1dd01701196ee263" // SHA-256 of "users/../../etc/passwd"
	)
	tests := []struct{ name, got, want string }{
		{"flat stream", StreamPath(StreamLayoutFlat, "users", key), "documents/users/DOC_" + hash},
		{"sharded stream", StreamPath(StreamLayoutSharded, "users", key), "documents/users/58/4a/DOC_" + hash},
		{"flat state", StatePath(StreamLayoutFlat, "users", key), "state/users/DOC_" + hash},
		{"sharded state", StatePath(StreamLayoutSharded, "users", key), "state/users/58/4a/DOC_" + hash},
		{"HDSPath", HDSPath("users", key), "documents/users/DOC_" + hash},
	}
	for _, tc := range tests {
		if tc.got != tc.want {
			t.Errorf("%s = %q, want %q", tc.name, tc.got, tc.want)
		}
	}
}

// TestDocumentPathsCleanUnvalidatedCollections pins what the path functions
// do with a collection that IsValidCollectionName would reject. They do not
// validate: the collection goes through path.Join, which cleans it. An empty
// collection or "." disappears from the path, a "/" adds directory levels,
// and ".." climbs out of the root: the stream and the state of a document of
// the collection ".." get the same path, at the top of the tree. The hash is
// still taken over the collection as given, so "a/b" and "a//b" share a
// directory and differ in the hash.
//
// This looks like a bug waiting for a caller that forgets to validate: the
// path functions are the last place that could refuse such a name. It is
// pinned because a refactor that built the path by concatenation (for speed,
// say) would give other paths for these names, and one that started to
// validate here would add a failure the functions cannot report today.
func TestDocumentPathsCleanUnvalidatedCollections(t *testing.T) {
	tests := []struct {
		name       string
		collection string
		hash       string // SHA-256 of collection + "/k"
		streamDir  string // what precedes the shard levels and DOC_<hash> in StreamPath
		stateDir   string // the same for StatePath
	}{
		{"empty", "", "399a8038ab60c59b5ed40f348f9c70d9d9551d896056ed5b16272d040ac0f976", "documents/", "state/"},
		{"dot", ".", "8d233d1872491ed55a7dd786e62ff7caf506a5617a241853c692ee7e8f90c88b", "documents/", "state/"},
		{"dot dot", "..", "a1876e0dbf2d17faddbafd6abfb4da7b34ebbc45b998ef68afe6644c48488c97", "", ""},
		{"two levels up", "../..", "1e634bbb1226501114c98ef7bd0e6f33d8fb997765e01fced93a417ad58dcab4", "../", "../"},
		{"slash", "a/b", "29725c58023047f576eae0c94c076eaa49bcc11c17014c6e3862232efc6f4f48", "documents/a/b/", "state/a/b/"},
		{"double slash", "a//b", "19b7ecc737ea3ef7730832c79f91809a29b0cb8f58119ffd845206c55d32e7d4", "documents/a/b/", "state/a/b/"},
		{"trailing slash", "a/", "d1e8c293de995d4d978ed00e220237d57687cbfac2f6cd7971c854fb48f150cf", "documents/a/", "state/a/"},
		{"leading slash", "/a", "8253dfc87f46ab3b9c7ebde16dcaa99de3a6671b2feb3ead9245f788f6bd76e2", "documents/a/", "state/a/"},
		{"dot dot inside", "a/../b", "300743de330e38ae9f72597771940f21be6a7692df0139d7a72cd52afa8b6c10", "documents/b/", "state/b/"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			doc := "DOC_" + tc.hash
			shards := tc.hash[0:2] + "/" + tc.hash[2:4] + "/"
			paths := []struct{ name, got, want string }{
				{"flat stream", StreamPath(StreamLayoutFlat, tc.collection, "k"), tc.streamDir + doc},
				{"sharded stream", StreamPath(StreamLayoutSharded, tc.collection, "k"), tc.streamDir + shards + doc},
				{"flat state", StatePath(StreamLayoutFlat, tc.collection, "k"), tc.stateDir + doc},
				{"sharded state", StatePath(StreamLayoutSharded, tc.collection, "k"), tc.stateDir + shards + doc},
				{"HDSPath", HDSPath(tc.collection, "k"), tc.streamDir + doc},
			}
			for _, p := range paths {
				if p.got != p.want {
					t.Errorf("%s = %q, want %q", p.name, p.got, p.want)
				}
			}
		})
	}
}

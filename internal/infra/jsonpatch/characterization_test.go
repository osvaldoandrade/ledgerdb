package jsonpatch

import (
	"context"
	"errors"
	"testing"
	"time"

	upstream "github.com/evanphx/json-patch/v5"
)

// apply runs the patcher with a live context.
func apply(doc, patch string) ([]byte, error) {
	return (Patcher{}).Apply(context.Background(), []byte(doc), []byte(patch))
}

// TestApplyOperations pins the result of every RFC 6902 operation, byte for
// byte. `doc patch` applies a patch with this adapter and stores the patch;
// the index, the integrity check and every read that rebuilds a document from
// its stream apply the stored patch again. The document a stream resolves to
// therefore depends on these results. A refactor that swapped the library, or
// set its options differently (negative array indexes, creating missing
// parents, tolerating a missing path on remove), would give other documents
// for the patches already stored.
//
// Edges worth knowing: "add" on an existing key replaces it in place, a new
// key goes to the end, "move" re-adds the key at the end, the path "" is the
// whole document, a negative array index counts from the end ("-1" removes or
// replaces the last element, yet "add" at "-1" appends after it), and an
// unknown member of an operation is ignored.
func TestApplyOperations(t *testing.T) {
	tests := []struct {
		name  string
		doc   string
		patch string
		want  string
	}{
		{"replace keeps the position of the key", `{"name":"Ada","n":1}`, `[{"op":"replace","path":"/name","value":"Grace"}]`, `{"name":"Grace","n":1}`},
		{"add puts a new key at the end", `{"name":"Ada"}`, `[{"op":"add","path":"/age","value":36}]`, `{"name":"Ada","age":36}`},
		{"add on an existing key replaces it in place", `{"name":"Ada","n":1}`, `[{"op":"add","path":"/name","value":"X"}]`, `{"name":"X","n":1}`},
		{"add null", `{"a":1}`, `[{"op":"add","path":"/b","value":null}]`, `{"a":1,"b":null}`},
		{"remove", `{"name":"Ada","age":36}`, `[{"op":"remove","path":"/age"}]`, `{"name":"Ada"}`},
		{"remove the last key", `{"a":null}`, `[{"op":"remove","path":"/a"}]`, `{}`},
		{"move re-adds at the end", `{"a":1,"b":2}`, `[{"op":"move","from":"/a","path":"/c"}]`, `{"b":2,"c":1}`},
		{"copy", `{"a":1,"b":2}`, `[{"op":"copy","from":"/a","path":"/c"}]`, `{"a":1,"b":2,"c":1}`},
		{"copy an array element", `{"a":[1,2]}`, `[{"op":"copy","from":"/a/0","path":"/a/-"}]`, `{"a":[1,2,1]}`},
		{"test that holds changes nothing", `{"a":1,"b":2}`, `[{"op":"test","path":"/a","value":1}]`, `{"a":1,"b":2}`},
		{"operations run in order", `{"n":1}`, `[{"op":"test","path":"/n","value":1},{"op":"replace","path":"/n","value":2},{"op":"add","path":"/m","value":3}]`, `{"n":2,"m":3}`},
		{"a later test sees the earlier change", `{"a":1}`, `[{"op":"replace","path":"/a","value":2},{"op":"test","path":"/a","value":2}]`, `{"a":2}`},
		{"nested path", `{"a":{"b":{"c":1}}}`, `[{"op":"replace","path":"/a/b/c","value":2}]`, `{"a":{"b":{"c":2}}}`},
		{"object inside an array", `{"a":[{"b":1},{"b":2}]}`, `[{"op":"remove","path":"/a/0/b"}]`, `{"a":[{},{"b":2}]}`},
		{"escaped pointer tokens", `{"a/b":1,"c~d":2}`, `[{"op":"replace","path":"/a~1b","value":9},{"op":"replace","path":"/c~0d","value":8}]`, `{"a/b":9,"c~d":8}`},
		{"array: append with -", `{"a":[1,2]}`, `[{"op":"add","path":"/a/-","value":3}]`, `{"a":[1,2,3]}`},
		{"array: add at the length appends", `[1,2,3]`, `[{"op":"add","path":"/3","value":9}]`, `[1,2,3,9]`},
		{"array: add inserts before the index", `[1,2,3]`, `[{"op":"add","path":"/1","value":9}]`, `[1,9,2,3]`},
		{"array: remove", `[1,2,3]`, `[{"op":"remove","path":"/0"}]`, `[2,3]`},
		{"array: remove at -1 takes the last", `[1,2,3]`, `[{"op":"remove","path":"/-1"}]`, `[1,2]`},
		{"array: replace at -1 changes the last", `[1,2,3]`, `[{"op":"replace","path":"/-1","value":9}]`, `[1,2,9]`},
		{"array: add at -1 appends", `[1,2,3]`, `[{"op":"add","path":"/-1","value":9}]`, `[1,2,3,9]`},
		{"array: add at -2 inserts before the last", `[1,2,3]`, `[{"op":"add","path":"/-2","value":9}]`, `[1,2,9,3]`},
		{"array: append to an empty one", `[]`, `[{"op":"add","path":"/-","value":1}]`, `[1]`},
		{"the empty path replaces the whole document", `{"a":1}`, `[{"op":"replace","path":"","value":{"b":2}}]`, `{"b":2}`},
		{"add at the empty path replaces it too", `{"a":1}`, `[{"op":"add","path":"","value":{"b":2}}]`, `{"b":2}`},
		{"an array can become an object", `[1]`, `[{"op":"replace","path":"","value":{"a":1}}]`, `{"a":1}`},
		{"an unknown member of an operation is ignored", `{"a":1}`, `[{"op":"add","path":"/b","value":2,"extra":true}]`, `{"a":1,"b":2}`},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := apply(tc.doc, tc.patch)
			if err != nil {
				t.Fatalf("Apply error = %v", err)
			}
			if string(got) != tc.want {
				t.Fatalf("Apply = %s, want %s", got, tc.want)
			}
		})
	}
}

// TestApplyOutputEncoding pins how the result is written, apart from what the
// operations change: the document is written again in compact form, with its
// keys in their original order, even when the patch is empty or null. Values
// the patch does not touch keep their text (a number keeps every digit and
// its exponent, a string keeps its \u escapes), except that "<", ">" and "&"
// come out as \u003c, \u003e and \u0026 everywhere. A document with a key
// twice comes out with the key twice, both with the last value, which looks
// like a bug of the library. The patch and index use cases canonicalise this
// output, but the replay of a stream hands it on as the document, so a
// refactor that decoded numbers into float64, sorted the keys or turned the
// escaping off would change the documents that reads rebuild.
func TestApplyOutputEncoding(t *testing.T) {
	tests := []struct {
		name  string
		doc   string
		patch string
		want  string
	}{
		{"an empty patch rewrites the document compactly", "{ \"name\" : \"Ada\" ,  \"n\" : [ 1 , 2 ] }\n", `[]`, `{"name":"Ada","n":[1,2]}`},
		{"a null patch does the same", `{ "name" : "Ada" }`, `null`, `{"name":"Ada"}`},
		{"white space inside a new value is dropped", `{"name":"Ada"}`, `[{"op":"replace","path":"/name","value": { "x" : 1 } }]`, `{"name":{"x":1}}`},
		{"white space around an object is dropped", "  {\"a\":1}\n", `[{"op":"add","path":"/b","value":2}]`, `{"a":1,"b":2}`},
		{"keys keep their order", `{"z":1,"a":2,"m":3}`, `[{"op":"add","path":"/b","value":4}]`, `{"z":1,"a":2,"m":3,"b":4}`},
		{"numbers keep their text", `{"n":12345678901234567890.123456789,"e":1E400}`, `[{"op":"add","path":"/c","value":1.0}]`, `{"n":12345678901234567890.123456789,"e":1E400,"c":1.0}`},
		{"string escapes keep their text", `{"a":"caf\u00e9","b":"日本"}`, `[{"op":"add","path":"/c","value":"\u00e9"}]`, `{"a":"caf\u00e9","b":"日本","c":"\u00e9"}`},
		{"HTML characters are escaped", `{"a":"<b>&"}`, `[{"op":"add","path":"/c","value":"<i>"}]`, `{"a":"\u003cb\u003e\u0026","c":"\u003ci\u003e"}`},
		{"a duplicated key is written twice with the last value", `{"a":1,"a":2}`, `[{"op":"add","path":"/c","value":1}]`, `{"a":2,"a":2,"c":1}`},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := apply(tc.doc, tc.patch)
			if err != nil {
				t.Fatalf("Apply error = %v", err)
			}
			if string(got) != tc.want {
				t.Fatalf("Apply = %s, want %s", got, tc.want)
			}
		})
	}
}

// TestApplyOnAnEmptyDocumentDoesNothing pins a surprising edge: when the
// document has no bytes the patch is not applied at all. The same empty
// document comes back (nil stays nil) with no error, whatever the patch says,
// even when it holds a test that cannot hold or removes a key that is not
// there. Only a patch that does not decode is still refused. This looks like
// a bug (an "add" on nothing could fail, or build a document), but it is
// what the library does and so what the code does today; a refactor that
// turned the empty document into an error or into "{}" would change the
// outcome for every caller that passes a document without bytes.
func TestApplyOnAnEmptyDocumentDoesNothing(t *testing.T) {
	patches := []string{
		`[]`,
		`[{"op":"add","path":"/a","value":1}]`,
		`[{"op":"test","path":"/a","value":1}]`,
		`[{"op":"remove","path":"/missing"}]`,
	}
	for _, patch := range patches {
		got, err := (Patcher{}).Apply(context.Background(), nil, []byte(patch))
		if err != nil || got != nil {
			t.Errorf("nil document, patch %s: Apply = %q, %v; want nil, nil", patch, got, err)
		}
		got, err = (Patcher{}).Apply(context.Background(), []byte{}, []byte(patch))
		if err != nil || got == nil || len(got) != 0 {
			t.Errorf("empty document, patch %s: Apply = %#v, %v; want an empty non-nil slice, nil", patch, got, err)
		}
	}

	got, err := (Patcher{}).Apply(context.Background(), nil, []byte(`not a patch`))
	if got != nil || err == nil || err.Error() != "decode patch: invalid state detected" {
		t.Errorf("nil document, invalid patch: Apply = %q, %v; want the decode error", got, err)
	}
}

// TestApplyRejectsAnInvalidPatch pins the errors for a patch that is not a
// JSON Patch: no output and "decode patch: " followed by the library's
// message, with the library's sentinel still matching through errors.Is. A
// patch that is not valid JSON is "invalid state detected", valid JSON of the
// wrong shape names the Go type it could not fill, and an operation that is
// unknown or incomplete is echoed back (its members sorted by name) with the
// reason. The patch is decoded before the document is looked at, so these
// errors win over a broken document. `doc patch` prints these texts, so a
// refactor that changed the prefix, validated the patch itself, or checked
// the document first would change what the user reads.
func TestApplyRejectsAnInvalidPatch(t *testing.T) {
	tests := []struct {
		name     string
		patch    string
		wantErr  string
		sentinel error
	}{
		{"no bytes", ``, "decode patch: invalid state detected", upstream.ErrInvalid},
		{"not JSON", `not json`, "decode patch: invalid state detected", upstream.ErrInvalid},
		{"cut off", `[{"op":"add","path":"/a","value":1}`, "decode patch: invalid state detected", upstream.ErrInvalid},
		{"text after the array", `[{"op":"add","path":"/a","value":1}] x`, "decode patch: invalid state detected", upstream.ErrInvalid},
		{"an object, not an array", `{"op":"add","path":"/a","value":1}`, "decode patch: json: cannot unmarshal object into Go value of type jsonpatch.Patch", nil},
		{"a string", `"x"`, "decode patch: json: cannot unmarshal string into Go value of type jsonpatch.Patch", nil},
		{"an array of numbers", `[1,2]`, "decode patch: json: cannot unmarshal number into Go value of type jsonpatch.Operation", nil},
		{"unknown operation", `[{"op":"bogus","path":"/name"}]`, `decode patch: invalid operation {"op":"bogus","path":"/name"}: unsupported operation`, nil},
		{"the operation name is case sensitive", `[{"op":"ADD","path":"/b","value":2}]`, `decode patch: invalid operation {"op":"ADD","path":"/b","value":2}: unsupported operation`, nil},
		{"no operation name", `[{"value":1,"path":"/name"}]`, `decode patch: invalid operation {"path":"/name","value":1}: unsupported operation`, nil},
		{"no path", `[{"op":"add","value":1}]`, `decode patch: invalid operation {"op":"add","value":1}: failed to decode 'path': operation missing path field: missing value`, upstream.ErrMissing},
		{"add without value", `[{"op":"add","path":"/x"}]`, `decode patch: invalid operation {"op":"add","path":"/x"}: failed to decode 'value': operation, missing value field: missing value`, upstream.ErrMissing},
		{"move without from", `[{"op":"move","path":"/b"}]`, `decode patch: invalid operation {"op":"move","path":"/b"}: failed to decode 'from': operation, missing from field: missing value`, upstream.ErrMissing},
		{"a valid operation before an invalid one", `[{"op":"add","path":"/b","value":2},{"op":"nope","path":"/b"}]`, `decode patch: invalid operation {"op":"nope","path":"/b"}: unsupported operation`, nil},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			for _, doc := range []string{`{"name":"Ada"}`, `this document is not JSON`} {
				got, err := apply(doc, tc.patch)
				if err == nil {
					t.Fatalf("document %s: Apply = %s, nil; want an error", doc, got)
				}
				if got != nil {
					t.Errorf("document %s: output = %q, want nil with the error", doc, got)
				}
				if err.Error() != tc.wantErr {
					t.Errorf("document %s: error = %q, want %q", doc, err, tc.wantErr)
				}
				if tc.sentinel != nil && !errors.Is(err, tc.sentinel) {
					t.Errorf("document %s: errors.Is(err, %q) = false", doc, tc.sentinel)
				}
			}
		})
	}

	// A nil patch is the same as one without bytes.
	got, err := (Patcher{}).Apply(context.Background(), []byte(`{"name":"Ada"}`), nil)
	if got != nil || err == nil || err.Error() != "decode patch: invalid state detected" {
		t.Errorf("nil patch: Apply = %q, %v; want the decode error", got, err)
	}
}

// TestApplyFailingTestOperation pins the "test" operation, the guard of a
// conditional patch. When the value differs the whole patch fails with
// "apply patch: testing value <path> failed: test failed", the library's
// ErrTestFailed matches, and there is no output: nothing of the patch is
// applied, whatever came before or after the test.
//
// It also pins how values are compared, which is not quite RFC 6902. Strings
// compare decoded (an escape equals its character), objects compare whatever
// the order of their keys, arrays compare in order. Numbers compare by their
// text, so 1 and 1.0 differ, although the RFC calls them equal. A test for
// null holds on a missing key, and a test without "value" holds only on a
// null. The last three look like bugs; they decide whether stored patches
// apply, so a refactor that "fixed" the comparison would make streams resolve
// to other documents.
func TestApplyFailingTestOperation(t *testing.T) {
	failing := []struct {
		name    string
		doc     string
		patch   string
		wantErr string
	}{
		{"another value", `{"name":"Ada"}`, `[{"op":"test","path":"/name","value":"Grace"}]`, "apply patch: testing value /name failed: test failed"},
		{"another type", `{"a":"1"}`, `[{"op":"test","path":"/a","value":1}]`, "apply patch: testing value /a failed: test failed"},
		{"a missing key", `{"name":"Ada"}`, `[{"op":"test","path":"/nope","value":"Grace"}]`, "apply patch: testing value /nope failed: test failed"},
		{"null against a value", `{"a":1}`, `[{"op":"test","path":"/a","value":null}]`, "apply patch: testing value /a failed: test failed"},
		{"a value against null", `{"a":null}`, `[{"op":"test","path":"/a","value":1}]`, "apply patch: testing value /a failed: test failed"},
		{"no value against a value", `{"a":1}`, `[{"op":"test","path":"/a"}]`, "apply patch: testing value /a failed: test failed"},
		{"1 against 1.0", `{"a":1.0}`, `[{"op":"test","path":"/a","value":1}]`, "apply patch: testing value /a failed: test failed"},
		{"10 against 1e1", `{"a":10}`, `[{"op":"test","path":"/a","value":1e1}]`, "apply patch: testing value /a failed: test failed"},
		{"1 against 1.0 inside an object", `{"a":{"x":1.0}}`, `[{"op":"test","path":"/a","value":{"x":1}}]`, "apply patch: testing value /a failed: test failed"},
		{"an array in another order", `{"a":[1,2]}`, `[{"op":"test","path":"/a","value":[2,1]}]`, "apply patch: testing value /a failed: test failed"},
		{"operations before the test are not kept", `{"a":1}`, `[{"op":"replace","path":"/a","value":2},{"op":"test","path":"/a","value":1}]`, "apply patch: testing value /a failed: test failed"},
		{"operations after the test do not run", `{"name":"Ada"}`, `[{"op":"test","path":"/name","value":"Grace"},{"op":"replace","path":"/name","value":"X"}]`, "apply patch: testing value /name failed: test failed"},
	}
	for _, tc := range failing {
		t.Run("fails: "+tc.name, func(t *testing.T) {
			got, err := apply(tc.doc, tc.patch)
			if err == nil {
				t.Fatalf("Apply = %s, nil; want the test to fail", got)
			}
			if got != nil {
				t.Errorf("output = %q, want nil with the error", got)
			}
			if err.Error() != tc.wantErr {
				t.Errorf("error = %q, want %q", err, tc.wantErr)
			}
			if !errors.Is(err, upstream.ErrTestFailed) {
				t.Errorf("errors.Is(err, ErrTestFailed) = false for %q", err)
			}
		})
	}

	holding := []struct {
		name  string
		doc   string
		patch string
		want  string
	}{
		{"the same string", `{"a":"x"}`, `[{"op":"test","path":"/a","value":"x"}]`, `{"a":"x"}`},
		{"an escape against its character", `{"a":"\u00e9"}`, "[{\"op\":\"test\",\"path\":\"/a\",\"value\":\"\u00e9\"}]", `{"a":"\u00e9"}`},
		{"the same number text", `{"a":1.0}`, `[{"op":"test","path":"/a","value":1.0}]`, `{"a":1.0}`},
		{"an object in another key order", `{"a":{"x":1,"y":2}}`, `[{"op":"test","path":"/a","value":{ "y" : 2, "x" : 1 }}]`, `{"a":{"x":1,"y":2}}`},
		{"the same array", `{"a":[1,2]}`, `[{"op":"test","path":"/a","value":[1, 2]}]`, `{"a":[1,2]}`},
		{"the whole document", `{"a":1}`, `[{"op":"test","path":"","value":{"a":1}}]`, `{"a":1}`},
		{"null against null", `{"a":null}`, `[{"op":"test","path":"/a","value":null}]`, `{"a":null}`},
		{"null against a missing key", `{"a":1}`, `[{"op":"test","path":"/b","value":null}]`, `{"a":1}`},
		{"no value against null", `{"a":null}`, `[{"op":"test","path":"/a"}]`, `{"a":null}`},
	}
	for _, tc := range holding {
		t.Run("holds: "+tc.name, func(t *testing.T) {
			got, err := apply(tc.doc, tc.patch)
			if err != nil {
				t.Fatalf("Apply error = %v", err)
			}
			if string(got) != tc.want {
				t.Fatalf("Apply = %s, want %s", got, tc.want)
			}
		})
	}
}

// TestApplyOperationErrors pins the errors of operations that cannot be
// applied to the document: "apply patch: " followed by the library's message,
// its sentinel matching through errors.Is, and no output, also when earlier
// operations of the patch had succeeded. A path that does not exist is an
// error for remove, replace, move and copy, and "add" does not create missing
// parents. A refactor that set the library's lenient options, or returned the
// partly patched document with the error, would change which patches are
// accepted and stored.
func TestApplyOperationErrors(t *testing.T) {
	tests := []struct {
		name     string
		doc      string
		patch    string
		wantErr  string
		sentinel error
	}{
		{"remove a missing key", `{"name":"Ada"}`, `[{"op":"remove","path":"/missing"}]`, "apply patch: error in remove for path: '/missing': unable to remove nonexistent key: missing: missing value", upstream.ErrMissing},
		{"remove the whole document", `{"a":1}`, `[{"op":"remove","path":""}]`, "apply patch: error in remove for path: '': unable to remove nonexistent key: : missing value", upstream.ErrMissing},
		{"replace a missing key", `{"name":"Ada"}`, `[{"op":"replace","path":"/missing","value":1}]`, "apply patch: replace operation does not apply: doc is missing key: /missing: missing value", upstream.ErrMissing},
		{"replace with a path without slash", `{"a":1}`, `[{"op":"replace","path":"a","value":2}]`, "apply patch: replace operation does not apply: doc is missing path: a: missing value", upstream.ErrMissing},
		{"add under a missing parent", `{"a":{}}`, `[{"op":"add","path":"/a/b/c","value":2}]`, `apply patch: add operation does not apply: doc is missing path: "/a/b/c": missing value`, upstream.ErrMissing},
		{"move a missing key", `{"name":"Ada"}`, `[{"op":"move","from":"/missing","path":"/x"}]`, "apply patch: error in move for path: 'missing': unable to get nonexistent key: missing: missing value", upstream.ErrMissing},
		{"move a key into itself", `{"a":{"b":1}}`, `[{"op":"move","from":"/a","path":"/a/c"}]`, "apply patch: move operation does not apply: doc is missing destination path: /a/c: missing value", upstream.ErrMissing},
		{"copy a missing key", `{"name":"Ada"}`, `[{"op":"copy","from":"/missing","path":"/x"}]`, "apply patch: error in copy for from: '/missing': unable to get nonexistent key: missing: missing value", upstream.ErrMissing},
		{"array: add past the end", `[1,2,3]`, `[{"op":"add","path":"/7","value":9}]`, "apply patch: error in add for path: '/7': Unable to access invalid index: 7: invalid index referenced", upstream.ErrInvalidIndex},
		{"array: remove before the start", `[1,2,3]`, `[{"op":"remove","path":"/-4"}]`, "apply patch: error in remove for path: '/-4': Unable to access invalid index: -4: invalid index referenced", upstream.ErrInvalidIndex},
		{"array: replace at the length", `[1,2,3]`, `[{"op":"replace","path":"/3","value":9}]`, "apply patch: replace operation does not apply: doc is missing key: /3: missing value", upstream.ErrMissing},
		{"array: an index that is not a number", `[1,2,3]`, `[{"op":"add","path":"/x","value":9}]`, `apply patch: error in add for path: '/x': value was not a proper array index: 'x': strconv.Atoi: parsing "x": invalid syntax`, nil},
		{"the second operation fails", `{"a":1}`, `[{"op":"replace","path":"/a","value":2},{"op":"remove","path":"/zz"}]`, "apply patch: error in remove for path: '/zz': unable to remove nonexistent key: zz: missing value", upstream.ErrMissing},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := apply(tc.doc, tc.patch)
			if err == nil {
				t.Fatalf("Apply = %s, nil; want an error", got)
			}
			if got != nil {
				t.Errorf("output = %q, want nil with the error", got)
			}
			if err.Error() != tc.wantErr {
				t.Errorf("error = %q, want %q", err, tc.wantErr)
			}
			if tc.sentinel != nil && !errors.Is(err, tc.sentinel) {
				t.Errorf("errors.Is(err, %q) = false", tc.sentinel)
			}
		})
	}
}

// TestApplyRejectsADocumentItCannotPatch pins the errors for a document that
// is not a JSON object or array: "apply patch: " followed by the library's
// message, and no output, even when the patch is empty. The messages name the
// library's internal types; they are what the user reads today. One case
// looks like a bug: an array with white space in front of it is refused,
// because the library decides between array and object by the first byte,
// while an object with white space in front is accepted. A refactor that
// trimmed the document, or validated it with another decoder, would change
// these texts and that edge.
func TestApplyRejectsADocumentItCannotPatch(t *testing.T) {
	tests := []struct {
		name     string
		doc      string
		patch    string
		wantErr  string
		sentinel error
	}{
		{"not JSON", `not json`, `[{"op":"add","path":"/a","value":1}]`, "apply patch: invalid state detected", upstream.ErrInvalid},
		{"not JSON, empty patch", `not json`, `[]`, "apply patch: invalid state detected", upstream.ErrInvalid},
		{"a string", `"x"`, `[{"op":"add","path":"/a","value":1}]`, "apply patch: json: cannot unmarshal string into Go value of type map[string]*jsonpatch.lazyNode", nil},
		{"a number, empty patch", `42`, `[]`, "apply patch: json: cannot unmarshal number into Go value of type map[string]*jsonpatch.lazyNode", nil},
		{"null", `null`, `[{"op":"add","path":"/a","value":1}]`, "apply patch: error in add for path: '/a': invalid value, expected object", upstream.ErrExpectedObject},
		{"null, empty patch", `null`, `[]`, "apply patch: json: error calling MarshalJSON for type *jsonpatch.partialDoc: invalid value, expected object", upstream.ErrExpectedObject},
		{"an array after a space", ` [1,2,3]`, `[{"op":"add","path":"/-","value":4}]`, "apply patch: json: cannot unmarshal array into Go value of type map[string]*jsonpatch.lazyNode", nil},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := apply(tc.doc, tc.patch)
			if err == nil {
				t.Fatalf("Apply = %s, nil; want an error", got)
			}
			if got != nil {
				t.Errorf("output = %q, want nil with the error", got)
			}
			if err.Error() != tc.wantErr {
				t.Errorf("error = %q, want %q", err, tc.wantErr)
			}
			if tc.sentinel != nil && !errors.Is(err, tc.sentinel) {
				t.Errorf("errors.Is(err, %q) = false", tc.sentinel)
			}
		})
	}
}

// TestApplyChecksTheContextFirst pins that a context that is already done
// wins over everything else: Apply returns the context's own error, unwrapped
// and without a prefix, and no output, whether or not the document and the
// patch are valid. A refactor that decoded first, or wrapped the context
// error like the others, would change what a cancelled command reports.
func TestApplyChecksTheContextFirst(t *testing.T) {
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	expired, cancelExpired := context.WithDeadline(context.Background(), time.Unix(0, 0))
	defer cancelExpired()

	tests := []struct {
		name  string
		ctx   context.Context
		doc   string
		patch string
		want  error
	}{
		{"cancelled, valid input", cancelled, `{"a":1}`, `[{"op":"add","path":"/b","value":2}]`, context.Canceled},
		{"cancelled, invalid patch", cancelled, `{"a":1}`, `not a patch`, context.Canceled},
		{"cancelled, invalid document", cancelled, `not a document`, `[]`, context.Canceled},
		{"deadline passed, valid input", expired, `{"a":1}`, `[{"op":"add","path":"/b","value":2}]`, context.DeadlineExceeded},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := (Patcher{}).Apply(tc.ctx, []byte(tc.doc), []byte(tc.patch))
			if err != tc.want {
				t.Fatalf("error = %v, want %v itself", err, tc.want)
			}
			if got != nil {
				t.Fatalf("output = %q, want nil", got)
			}
		})
	}
}

// TestApplyLeavesItsInputsAlone pins that Apply neither changes the document
// and the patch it is given nor returns a slice that shares their memory: the
// use cases keep both (the patch is stored, the document is the state they
// read) and go on using them after the call. A refactor that patched in
// place, or returned a view into the input to save a copy, would corrupt the
// caller's data.
func TestApplyLeavesItsInputsAlone(t *testing.T) {
	const (
		docText   = `{"a":1,"keep":"<this>"}`
		patchText = `[{"op":"add","path":"/b","value":2}]`
	)
	doc, patch := []byte(docText), []byte(patchText)

	got, err := (Patcher{}).Apply(context.Background(), doc, patch)
	if err != nil {
		t.Fatalf("Apply error = %v", err)
	}
	const want = `{"a":1,"keep":"\u003cthis\u003e","b":2}`
	if string(got) != want {
		t.Fatalf("Apply = %s, want %s", got, want)
	}
	if string(doc) != docText || string(patch) != patchText {
		t.Fatalf("Apply changed its input: document %s, patch %s", doc, patch)
	}

	for i := range got {
		got[i] = 'X'
	}
	if string(doc) != docText || string(patch) != patchText {
		t.Fatalf("the output shares memory with the input: document %s, patch %s", doc, patch)
	}

	again, err := (Patcher{}).Apply(context.Background(), doc, patch)
	if err != nil {
		t.Fatalf("second Apply error = %v", err)
	}
	if string(again) != want {
		t.Fatalf("second Apply = %s, want %s", again, want)
	}
}

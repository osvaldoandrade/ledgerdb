package doc

import (
	"encoding/base64"
	"errors"
	"strings"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// Characterization tests of the doc-log cursor (cursor.go). A cursor is
// handed to callers and comes back in a later call, possibly from another
// release, so its bytes and the errors for a bad one are part of the public
// contract of `doc log --cursor` and of the SDK.

// TestCharCursorEncodingVectors pins the bytes of a cursor: unpadded
// base64url of a JSON object with the keys v, ts, h and n in that order,
// version 2, the tx file's base name under n, and no n at all when the
// entry's path is unknown. A caller may hold a cursor across an upgrade; a
// refactor that reorders the fields or changes the alphabet would still
// decode its own cursors and so pass every round-trip test.
func TestCharCursorEncodingVectors(t *testing.T) {
	if LogCursorVersion != 2 {
		t.Fatalf("LogCursorVersion = %d", LogCursorVersion)
	}
	for _, tc := range []struct {
		entry     chain.Entry
		wantJSON  string
		wantToken string
	}{
		{
			chain.Entry{Hash: "abc123", Path: "documents/users/DOC_x/tx/1700000000000000000_patch.txpb", Tx: domain.Transaction{Timestamp: 42}},
			`{"v":2,"ts":42,"h":"abc123","n":"1700000000000000000_patch.txpb"}`,
			"eyJ2IjoyLCJ0cyI6NDIsImgiOiJhYmMxMjMiLCJuIjoiMTcwMDAwMDAwMDAwMDAwMDAwMF9wYXRjaC50eHBiIn0",
		},
		{
			chain.Entry{Hash: "abc123", Tx: domain.Transaction{Timestamp: 42}},
			`{"v":2,"ts":42,"h":"abc123"}`,
			"eyJ2IjoyLCJ0cyI6NDIsImgiOiJhYmMxMjMifQ",
		},
		{
			// Only the entry's hash, path and timestamp are used.
			chain.Entry{Hash: "6dca2270a5aaa23e414cde5bfeac0fd4efc09ed181e8c2f1f7549d3c5508e269", Path: "current.txpb",
				Tx: domain.Transaction{TxID: "01H", Timestamp: 1700000000000000000, Collection: "users", DocID: "u1", Op: domain.TxOpPut, ParentHash: "p"}},
			`{"v":2,"ts":1700000000000000000,"h":"6dca2270a5aaa23e414cde5bfeac0fd4efc09ed181e8c2f1f7549d3c5508e269","n":"current.txpb"}`,
			"eyJ2IjoyLCJ0cyI6MTcwMDAwMDAwMDAwMDAwMDAwMCwiaCI6IjZkY2EyMjcwYTVhYWEyM2U0MTRjZGU1YmZlYWMwZmQ0ZWZjMDllZDE4MWU4YzJmMWY3NTQ5ZDNjNTUwOGUyNjkiLCJuIjoiY3VycmVudC50eHBiIn0",
		},
	} {
		token := encodeLogCursor(tc.entry)
		raw, err := base64.RawURLEncoding.DecodeString(token)
		if err != nil || string(raw) != tc.wantJSON {
			t.Errorf("cursor of %+v decodes to %s (%v), want %s", tc.entry, raw, err, tc.wantJSON)
		}
		if token != tc.wantToken {
			t.Errorf("cursor of %+v = %s, want %s", tc.entry, token, tc.wantToken)
		}
	}
}

// TestCharCursorDecodingVectors pins what decodes: no cursor at all (the
// zero value, no error), version 1 cursors of earlier releases (a file name
// in one is dropped, so they resume by hash), and version 2 cursors with or
// without a file name. The timestamp is carried but never checked, and
// unknown keys are ignored. The fixed tokens are what released versions
// emitted, so they must keep decoding.
func TestCharCursorDecodingVectors(t *testing.T) {
	if got, err := decodeLogCursor(""); err != nil || got != (logCursor{}) {
		t.Fatalf("no cursor = %+v, %v", got, err)
	}
	for _, tc := range []struct {
		token string
		want  logCursor
	}{
		{"eyJ2IjoxLCJ0cyI6NDIsImgiOiJhYmMxMjMifQ", logCursor{Version: 1, Timestamp: 42, TxHash: "abc123"}},
		{"eyJ2IjoyLCJ0cyI6NDIsImgiOiJhYmMxMjMifQ", logCursor{Version: 2, Timestamp: 42, TxHash: "abc123"}},
		{"eyJ2IjoyLCJ0cyI6NDIsImgiOiJhYmMxMjMiLCJuIjoiMTcwMDAwMDAwMDAwMDAwMDAwMF9wYXRjaC50eHBiIn0",
			logCursor{Version: 2, Timestamp: 42, TxHash: "abc123", Name: "1700000000000000000_patch.txpb"}},
	} {
		if got, err := decodeLogCursor(tc.token); err != nil || got != tc.want {
			t.Errorf("decodeLogCursor(%s) = %+v, %v; want %+v", tc.token, got, err, tc.want)
		}
	}
	for _, tc := range []struct {
		json string
		want logCursor
	}{
		{`{"v":1,"ts":42,"h":"abc123","n":"../HEAD"}`, logCursor{Version: 1, Timestamp: 42, TxHash: "abc123"}},
		{`{"v":2,"h":"x"}`, logCursor{Version: 2, TxHash: "x"}},
		{`{"v":2,"ts":-5,"h":"x","n":"anything goes.txt"}`, logCursor{Version: 2, Timestamp: -5, TxHash: "x", Name: "anything goes.txt"}},
		{`{"v":2,"h":"x","later":"field"}`, logCursor{Version: 2, TxHash: "x"}},
	} {
		token := base64.RawURLEncoding.EncodeToString([]byte(tc.json))
		if got, err := decodeLogCursor(token); err != nil || got != tc.want {
			t.Errorf("decodeLogCursor(%s) = %+v, %v; want %+v", tc.json, got, err, tc.want)
		}
	}
}

// TestCharCursorDecodingErrors pins the error of every cursor that is
// refused. All of them are ErrInvalidCursor (the SDK turns it into its own
// sentinel) with a detail in the message; the cause is text only, not part
// of the chain. The checks run in a fixed order: encoding, JSON, version, file
// name, hash. A version 2 file name may be anything but ".", ".." or a name
// with a path separator or a NUL, which is what keeps a cursor from steering
// the read outside the stream. The messages of the base64 package are
// pinned in full; those of the JSON decoder differ between Go releases, so
// only their prefix is.
func TestCharCursorDecodingErrors(t *testing.T) {
	if ErrInvalidCursor.Error() != "invalid cursor" {
		t.Fatalf("ErrInvalidCursor = %q", ErrInvalidCursor)
	}
	check := func(label, token, want string, exact bool) {
		t.Helper()
		got, err := decodeLogCursor(token)
		if err == nil || !errors.Is(err, ErrInvalidCursor) || errors.Unwrap(err) != ErrInvalidCursor || got != (logCursor{}) {
			t.Errorf("%s: decodeLogCursor = %+v, %v; want ErrInvalidCursor and no cursor", label, got, err)
			return
		}
		if (exact && err.Error() != want) || !strings.HasPrefix(err.Error(), want) {
			t.Errorf("%s: error %q, want %q", label, err, want)
		}
	}

	check("not base64", "!!!", "invalid cursor: illegal base64 data at input byte 0", true)
	check("blank", " ", "invalid cursor: illegal base64 data at input byte 0", true)
	check("standard alphabet", "eyJ2IjoyLCJoIjoieD8_In0+", "invalid cursor: illegal base64 data at input byte 23", true)
	check("padded", "eyJ2IjoxfQ==", "invalid cursor: illegal base64 data at input byte 10", true)

	for label, tc := range map[string]struct {
		json  string
		want  string
		exact bool
	}{
		"truncated JSON":         {`{`, "invalid cursor: ", false},
		"not an object":          {`[]`, "invalid cursor: ", false},
		"version as a string":    {`{"v":"2","h":"x"}`, "invalid cursor: ", false},
		"trailing data":          {`{"v":2,"h":"x"} x`, "invalid cursor: ", false},
		"null":                   {`null`, "invalid cursor: unsupported version 0", true},
		"empty object":           {`{}`, "invalid cursor: unsupported version 0", true},
		"no version":             {`{"ts":1,"h":"x"}`, "invalid cursor: unsupported version 0", true},
		"version 0":              {`{"v":0,"h":"x"}`, "invalid cursor: unsupported version 0", true},
		"version 3":              {`{"v":3,"h":"x"}`, "invalid cursor: unsupported version 3", true},
		"negative version":       {`{"v":-1,"h":"x"}`, "invalid cursor: unsupported version -1", true},
		"v1 without hash":        {`{"v":1,"ts":1}`, "invalid cursor: missing tx hash", true},
		"v1 with an empty hash":  {`{"v":1,"ts":1,"h":""}`, "invalid cursor: missing tx hash", true},
		"v2 without hash":        {`{"v":2,"n":"1_put.txpb"}`, "invalid cursor: missing tx hash", true},
		"v2 name is dot":         {`{"v":2,"h":"x","n":"."}`, "invalid cursor: invalid tx file name", true},
		"v2 name is dot dot":     {`{"v":2,"h":"x","n":".."}`, "invalid cursor: invalid tx file name", true},
		"v2 name with slash":     {`{"v":2,"h":"x","n":"../HEAD"}`, "invalid cursor: invalid tx file name", true},
		"v2 name with backslash": {`{"v":2,"h":"x","n":"a\\b"}`, "invalid cursor: invalid tx file name", true},
		"v2 name with NUL":       {`{"v":2,"h":"x","n":"a\u0000b"}`, "invalid cursor: invalid tx file name", true},
		// The file name is checked before the hash.
		"v2 bad name and no hash": {`{"v":2,"n":"a/b"}`, "invalid cursor: invalid tx file name", true},
	} {
		check(label, base64.RawURLEncoding.EncodeToString([]byte(tc.json)), tc.want, tc.exact)
	}
}

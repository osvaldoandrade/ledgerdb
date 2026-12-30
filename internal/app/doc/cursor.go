package doc

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"strings"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
)

// LogCursorVersion is the cursor schema version LogPaginated emits. The cursor
// format is versioned so callers stay compatible when the encoding evolves:
//
//   - v1 {v, ts, h}: anchors on the tx hash; resuming re-reads the chain from
//     the head (O(history)). Accepted, never emitted.
//   - v2 {v, ts, h, n}: adds the tx file name, so a page resumes at that file
//     and reads only the next page (O(limit)).
const LogCursorVersion = 2

// ErrInvalidCursor is returned when a supplied cursor cannot be decoded or is
// for an unsupported version. The reason follows in the text, outside the
// chain of wrapped errors; a cursor that decodes but names a transaction the
// full read does not find on the head chain gets the bare sentinel (see
// LogService.LogPaginated for the cursor a walk resumes from without that
// proof).
// Why the reason is not wrapped (%v, not %w): the errors of the decoders
// (base64.CorruptInputError, *json.SyntaxError) are no part of this
// package's contract, and TestCharCursorDecodingErrors pins that the chain
// of a refused cursor is the sentinel alone (errors.Unwrap gives it).
var ErrInvalidCursor = errors.New("invalid cursor")

// logCursor is the in-memory representation of a doc-log cursor. Entries are
// emitted head-first (newest -> oldest), so callers anchor on the last entry
// they have seen. The zero value stands for no cursor: a page from the head.
//
// Invariant: a decoded cursor has a TxHash, and its Name, when set, is a
// plain file name (see decodeLogCursor). The field order is the key order
// of the encoding, which callers may hold across releases.
type logCursor struct {
	Version   int    `json:"v"`
	Timestamp int64  `json:"ts"`
	TxHash    string `json:"h"`
	// Name is the base name of the anchor's tx file (v2 only).
	Name string `json:"n,omitempty"`
}

// encodeLogCursor renders a v2 cursor anchored on entry as opaque base64(JSON):
// unpadded base64url of {"v":2,"ts":…,"h":…,"n":…}, without n when the entry's
// path is unknown. Only the entry's hash, path and timestamp are used.
//
// Concurrency: pure; safe from any goroutine.
//
// Time: O(n) | Space: O(n), where n is the length of the hash and the path.
func encodeLogCursor(entry chain.Entry) string {
	payload := logCursor{Version: LogCursorVersion, Timestamp: entry.Tx.Timestamp, TxHash: entry.Hash}
	if entry.Path != "" {
		payload.Name = path.Base(entry.Path)
	}
	// Marshaling a struct of numbers and strings cannot fail.
	raw, _ := json.Marshal(payload)
	return base64.RawURLEncoding.EncodeToString(raw)
}

// decodeLogCursor parses an opaque cursor produced by encodeLogCursor (v2) or
// by earlier releases (v1). An empty token is no cursor: the zero value.
//
// Guarantees: a v1 cursor comes back without a name, even when it carries
// one, so it resumes by hash. The timestamp is carried but never checked,
// and unknown keys are ignored.
// Errors: ErrInvalidCursor, wrapped with the reason in the text only, for a
// token that is not unpadded base64url, then for one that is not a JSON
// object of the expected types, then for a version other than 1 and 2, a
// v2 name that is not a plain file name, a missing hash, checked in this
// order.
// Concurrency: pure; safe from any goroutine.
//
// Time: O(n) | Space: O(n), where n is the length of token.
func decodeLogCursor(token string) (logCursor, error) {
	if token == "" {
		return logCursor{}, nil
	}
	raw, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil {
		return logCursor{}, fmt.Errorf("%w: %v", ErrInvalidCursor, err) //nolint:errorlint // the cause stays text: TestCharCursorDecodingErrors pins ErrInvalidCursor as all the error wraps
	}
	var c logCursor
	if err := json.Unmarshal(raw, &c); err != nil {
		return logCursor{}, fmt.Errorf("%w: %v", ErrInvalidCursor, err) //nolint:errorlint // the cause stays text: TestCharCursorDecodingErrors pins ErrInvalidCursor as all the error wraps
	}
	switch c.Version {
	case 1:
		c.Name = ""
	case 2:
		// The name becomes WalkOptions.From: a cursor must never steer the
		// walk outside the stream's tx directory. Empty resumes by hash.
		if c.Name == "." || c.Name == ".." || strings.ContainsAny(c.Name, "/\\\x00") {
			return logCursor{}, fmt.Errorf("%w: invalid tx file name", ErrInvalidCursor)
		}
	default:
		return logCursor{}, fmt.Errorf("%w: unsupported version %d", ErrInvalidCursor, c.Version)
	}
	if c.TxHash == "" {
		return logCursor{}, fmt.Errorf("%w: missing tx hash", ErrInvalidCursor)
	}
	return c, nil
}

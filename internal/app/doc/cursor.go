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
//     the head (O(history)). Still accepted.
//   - v2 {v, ts, h, n}: adds the tx file name, so a page resumes at that file
//     and reads only the next page (O(limit)).
const LogCursorVersion = 2

// ErrInvalidCursor is returned when a supplied cursor cannot be decoded or is
// for an unsupported version.
var ErrInvalidCursor = errors.New("invalid cursor")

// logCursor is the in-memory representation of a doc-log cursor. Entries are
// emitted head-first (newest -> oldest), so callers anchor on the last entry
// they have seen.
type logCursor struct {
	Version   int    `json:"v"`
	Timestamp int64  `json:"ts"`
	TxHash    string `json:"h"`
	// Name is the base name of the anchor's tx file (v2 only).
	Name string `json:"n,omitempty"`
}

// encodeLogCursor renders a v2 cursor anchored on entry as opaque base64(JSON).
func encodeLogCursor(entry chain.Entry) string {
	payload := logCursor{
		Version:   LogCursorVersion,
		Timestamp: entry.Tx.Timestamp,
		TxHash:    entry.Hash,
	}
	if entry.Path != "" {
		payload.Name = path.Base(entry.Path)
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		// Marshaling a struct with primitive fields cannot fail in practice.
		return ""
	}
	return base64.RawURLEncoding.EncodeToString(raw)
}

// decodeLogCursor parses an opaque cursor produced by encodeLogCursor (v2) or
// by earlier releases (v1).
func decodeLogCursor(token string) (logCursor, error) {
	if token == "" {
		return logCursor{}, nil
	}
	raw, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil {
		return logCursor{}, fmt.Errorf("%w: %v", ErrInvalidCursor, err)
	}
	var c logCursor
	if err := json.Unmarshal(raw, &c); err != nil {
		return logCursor{}, fmt.Errorf("%w: %v", ErrInvalidCursor, err)
	}
	switch c.Version {
	case 1:
		// v1 had no file name; ignore one if present so it resumes by hash.
		c.Name = ""
	case 2:
		if !validTxFileName(c.Name) {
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

// validTxFileName accepts an empty name (resume by hash) or a plain file name;
// a cursor must never steer the walk outside the stream's tx directory.
func validTxFileName(name string) bool {
	if name == "" {
		return true
	}
	if name == "." || name == ".." || strings.ContainsAny(name, "/\\\x00") {
		return false
	}
	return true
}

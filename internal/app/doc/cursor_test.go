package doc

import (
	"encoding/base64"
	"errors"
	"strings"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

func TestEncodeDecodeLogCursorRoundTrip(t *testing.T) {
	entry := chain.Entry{
		Hash: "abc123",
		Path: "documents/users/DOC_x/tx/1700000000000000000_patch.txpb",
		Tx:   domain.Transaction{Timestamp: 42},
	}
	token := encodeLogCursor(entry)
	if token == "" {
		t.Fatal("expected non-empty cursor token")
	}

	decoded, err := decodeLogCursor(token)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if decoded.TxHash != entry.Hash || decoded.Timestamp != 42 {
		t.Fatalf("round-trip mismatch: %+v", decoded)
	}
	if decoded.Version != LogCursorVersion || LogCursorVersion != 2 {
		t.Fatalf("expected version 2, got %d", decoded.Version)
	}
	if decoded.Name != "1700000000000000000_patch.txpb" {
		t.Fatalf("expected the tx file base name, got %q", decoded.Name)
	}
}

func TestDecodeLogCursorAcceptsV1(t *testing.T) {
	// {"v":1,"ts":42,"h":"abc123"} as emitted by earlier releases.
	token := base64.RawURLEncoding.EncodeToString([]byte(`{"v":1,"ts":42,"h":"abc123"}`))
	decoded, err := decodeLogCursor(token)
	if err != nil {
		t.Fatalf("v1 cursor rejected: %v", err)
	}
	if decoded.Version != 1 || decoded.TxHash != "abc123" || decoded.Name != "" {
		t.Fatalf("unexpected v1 decode: %+v", decoded)
	}
}

func TestDecodeLogCursorRejectsGarbage(t *testing.T) {
	if _, err := decodeLogCursor("!!!not-base64!!!"); !errors.Is(err, ErrInvalidCursor) {
		t.Fatalf("expected ErrInvalidCursor, got %v", err)
	}
}

func TestDecodeLogCursorRejectsWrongVersion(t *testing.T) {
	// {"v":99,"ts":1,"h":"x"} base64url'd
	const token = "eyJ2Ijo5OSwidHMiOjEsImgiOiJ4In0"
	_, err := decodeLogCursor(token)
	if !errors.Is(err, ErrInvalidCursor) {
		t.Fatalf("expected ErrInvalidCursor, got %v", err)
	}
	if !strings.Contains(err.Error(), "unsupported version") {
		t.Fatalf("expected version error, got %v", err)
	}
}

func TestDecodeLogCursorRejectsEmptyHash(t *testing.T) {
	// {"v":1,"ts":1,"h":""} base64url'd
	const token = "eyJ2IjoxLCJ0cyI6MSwiaCI6IiJ9"
	if _, err := decodeLogCursor(token); !errors.Is(err, ErrInvalidCursor) {
		t.Fatalf("expected ErrInvalidCursor, got %v", err)
	}
}

func TestDecodeLogCursorRejectsPathEscape(t *testing.T) {
	for _, name := range []string{"../HEAD", "..", "a/b.txpb", `a\b.txpb`} {
		raw := `{"v":2,"ts":1,"h":"x","n":"` + strings.ReplaceAll(name, `\`, `\\`) + `"}`
		token := base64.RawURLEncoding.EncodeToString([]byte(raw))
		if _, err := decodeLogCursor(token); !errors.Is(err, ErrInvalidCursor) {
			t.Fatalf("name %q: expected ErrInvalidCursor, got %v", name, err)
		}
	}
}

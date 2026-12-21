package ledgerdbsdk

import (
	"errors"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo"
)

func TestConfigDurabilityValidated(t *testing.T) {
	dir := t.TempDir()
	for _, value := range []Durability{"", DurabilityFull, DurabilityOrdered, DurabilityRelaxed} {
		if _, err := New(Config{RepoPath: dir, Durability: value}); err != nil {
			t.Fatalf("durability %q: %v", value, err)
		}
	}
	if _, err := New(Config{RepoPath: dir, Durability: "fast"}); !errors.Is(err, gitrepo.ErrInvalidDurability) {
		t.Fatalf("expected ErrInvalidDurability, got %v", err)
	}
}

func TestDefaultDurabilityIsOrdered(t *testing.T) {
	if got := sdkDurability(""); got != DurabilityOrdered {
		t.Fatalf("default durability = %q, want ordered", got)
	}
	if got := sdkDurability(DurabilityFull); got != DurabilityFull {
		t.Fatalf("explicit full became %q", got)
	}
	if got, err := gitrepo.ParseDurability(string(sdkDurability("  "))); err != nil || got != gitrepo.DurabilityOrdered {
		t.Fatalf("blank durability parsed as %q, %v", got, err)
	}
}

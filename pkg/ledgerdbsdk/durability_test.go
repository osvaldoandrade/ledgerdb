package ledgerdbsdk

import (
	"errors"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// TestConfigDurabilityValidated checks that New accepts the empty durability
// and the three levels, even on a directory that is not a repository yet,
// and rejects any other value with an error wrapping
// domain.ErrInvalidDurability: a misspelt setting fails when the client is
// made, not at its first write.
func TestConfigDurabilityValidated(t *testing.T) {
	dir := t.TempDir()
	for _, value := range []Durability{"", DurabilityFull, DurabilityOrdered, DurabilityRelaxed} {
		if _, err := New(Config{RepoPath: dir, Durability: value}); err != nil {
			t.Fatalf("durability %q: %v", value, err)
		}
	}
	if _, err := New(Config{RepoPath: dir, Durability: "fast"}); !errors.Is(err, domain.ErrInvalidDurability) {
		t.Fatalf("expected ErrInvalidDurability, got %v", err)
	}
}

// TestDefaultDurabilityIsOrdered checks that sdkDurability gives an empty
// or blank setting the SDK default, ordered, which domain.ParseDurability
// accepts, and leaves an explicit level as it is. The git adapter would
// take full for an empty setting, at the cost of a device flush per write.
func TestDefaultDurabilityIsOrdered(t *testing.T) {
	if got := sdkDurability(""); got != DurabilityOrdered {
		t.Fatalf("default durability = %q, want ordered", got)
	}
	if got := sdkDurability(DurabilityFull); got != DurabilityFull {
		t.Fatalf("explicit full became %q", got)
	}
	if got, err := domain.ParseDurability(string(sdkDurability("  "))); err != nil || got != domain.DurabilityOrdered {
		t.Fatalf("blank durability parsed as %q, %v", got, err)
	}
}

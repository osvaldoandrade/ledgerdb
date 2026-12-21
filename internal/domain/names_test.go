package domain

import (
	"strings"
	"testing"
)

func TestIsValidCollectionNameAcceptsExistingNames(t *testing.T) {
	valid := []string{
		"app_documents",
		"approved-destinations",
		"Users",
		"orders-2024",
		"a",
		"links",
		"v1.2",
		"a..b",
		"..hidden",
		"trailing.",
		"café",
		"日本語",
		"emoji😀",
		"UPPER_lower-123",
		"my users",
		strings.Repeat("x", MaxCollectionNameBytes),
	}
	for _, name := range valid {
		if !IsValidCollectionName(name) {
			t.Errorf("expected %q to be valid", name)
		}
	}
}

func TestIsValidCollectionNameRejectsUnsafeNames(t *testing.T) {
	invalid := map[string]string{
		"empty":                "",
		"dot":                  ".",
		"dot dot":              "..",
		"slash":                "a/b",
		"leading slash":        "/users",
		"traversal":            "../users",
		"backslash":            `a\b`,
		"NUL":                  "a\x00b",
		"newline":              "users\n",
		"tab":                  "a\tb",
		"carriage return":      "a\rb",
		"DEL":                  "a\x7fb",
		"C1 control":           "a\u0085b",
		"leading space":        " users",
		"trailing space":       "users ",
		"no-break space":       "a\u00a0b",
		"ideographic space":    "a\u3000b",
		"line separator":       "a\u2028b",
		"too long":             strings.Repeat("x", MaxCollectionNameBytes+1),
		"too long (multibyte)": strings.Repeat("é", MaxCollectionNameBytes/2+1),
	}
	for label, name := range invalid {
		if IsValidCollectionName(name) {
			t.Errorf("%s: expected %q to be invalid", label, name)
		}
	}
}

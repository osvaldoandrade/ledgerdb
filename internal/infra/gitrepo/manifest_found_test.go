package gitrepo

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// TestResolveManifestFoundTellsTheTwoDefaultsApart checks the answer
// ResolveManifestFound adds to ResolveManifest's: false for a path that
// holds neither db.yaml nor a repository, a directory that is missing and
// one that is empty alike, and true whenever something answered: a
// repository without documents, whose source is the defaults too, one whose
// documents tell the format, and a db.yaml, with or without a repository
// around it. A failure answers false. In every case the manifest, the
// source and the error are those ResolveManifest returns, which is the same
// call without that answer: the CLI and the stores read it.
//
// The SDK decides by it whether a client was made before its repository;
// it read main a second time to learn what the detection had just met.
func TestResolveManifestFoundTellsTheTwoDefaultsApart(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	missing := filepath.Join(t.TempDir(), "nothing")
	empty := t.TempDir()
	bare := initFormatTestRepo(t)
	documents := initFormatTestRepo(t)
	putFormatTestDoc(t, documents, domain.StreamLayoutFlat, domain.HistoryModeAmend, "users", "u1")
	file := initFormatTestRepo(t)
	writeManifestTestFile(t, file, "version: 2\nname: x\nstream_layout: flat\nhistory_mode: append\n")
	fileAlone := t.TempDir()
	writeManifestTestFile(t, fileAlone, "version: 2\nname: x\nstream_layout: flat\nhistory_mode: append\n")
	damaged := initFormatTestRepo(t)
	writeManifestTestFile(t, damaged, "version: 2\nstream_layout: shardd\n")
	ambiguous := initFormatTestRepo(t)
	putFormatTestDoc(t, ambiguous, domain.StreamLayoutSharded, domain.HistoryModeAppend, "users", "u1")
	putFormatTestDoc(t, ambiguous, domain.StreamLayoutFlat, domain.HistoryModeAppend, "orders", "o1")

	cases := []struct {
		name, path string
		source     ManifestSource
		found      bool
		fails      bool
	}{
		{"a directory that is missing", missing, ManifestSourceDefault, false, false},
		{"an empty directory", empty, ManifestSourceDefault, false, false},
		{"a repository without documents", bare, ManifestSourceDefault, true, false},
		{"a repository with documents", documents, ManifestSourceDetected, true, false},
		{"a repository with db.yaml", file, ManifestSourceFile, true, false},
		{"db.yaml without a repository", fileAlone, ManifestSourceFile, true, false},
		{"a damaged db.yaml", damaged, "", false, true},
		{"documents that disagree", ambiguous, "", false, true},
	}
	for _, c := range cases {
		manifest, source, found, err := testRuntime.ResolveManifestFound(ctx, c.path, c.path)
		if source != c.source || found != c.found || (err != nil) != c.fails {
			t.Errorf("%s: source %q, found %v, error %v; want %q, %v, failure %v", c.name, source, found, err, c.source, c.found, c.fails)
		}
		plain, plainSource, plainErr := testRuntime.ResolveManifest(ctx, c.path, c.path)
		if !charSameManifest(plain, manifest) || plainSource != source || (plainErr == nil) != (err == nil) || plainErr != nil && plainErr.Error() != err.Error() {
			t.Errorf("%s: ResolveManifest = %+v from %q, %v; ResolveManifestFound = %+v from %q, %v", c.name, plain, plainSource, plainErr, manifest, source, err)
		}
		if c.source == ManifestSourceDefault {
			want := domain.Manifest{Version: domain.ManifestVersion, Name: filepath.Base(c.path), StreamLayout: domain.DefaultStreamLayout, HistoryMode: domain.DefaultHistoryMode}
			if !charSameManifest(manifest, want) {
				t.Errorf("%s: manifest %+v, want the defaults %+v", c.name, manifest, want)
			}
		}
	}
	if _, _, _, err := testRuntime.ResolveManifestFound(ctx, ambiguous, ambiguous); !errors.Is(err, domain.ErrFormatAmbiguous) {
		t.Errorf("documents that disagree: %v does not match domain.ErrFormatAmbiguous", err)
	}
}

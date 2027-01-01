package remote

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/go-git/go-git/v5/plumbing"

	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo/gitexec"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo/objstore"
)

// TestAPushSendsTheTokenOfTheURLItGoesTo pushes to an origin that is fetched
// from one host and pushed to another (remote.origin.pushurl, or a second
// url), with a GitHub token in the environment: the credentials are those
// AuthForURL gives the URL of the push, so the token stays home when only
// the fetch is GitHub's, and goes along when only the push is. The names
// localhost and 127.0.0.1 of one server stand for the two hosts, GH_HOST
// making the first GitHub's.
func TestAPushSendsTheTokenOfTheURLItGoesTo(t *testing.T) {
	var sent []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, password, _ := r.BasicAuth()
		sent = append(sent, r.Host[:strings.LastIndexByte(r.Host, ':')]+" "+password)
		w.WriteHeader(http.StatusForbidden)
	}))
	defer server.Close()
	other := server.URL + "/db.git"
	github := strings.Replace(other, "127.0.0.1", "localhost", 1)
	t.Setenv(envGitToken, "")
	t.Setenv(envGHCLIToken, "")
	t.Setenv(envGHServer, "")
	t.Setenv(envGHToken, "secret")
	t.Setenv(envGHHost, "localhost")

	h := newTestHistory(t)
	local := h.commit(t, "ours")
	ops := objstore.PlatformOps()
	o := &Origin{Git: &gitexec.Program{Bin: filepath.Join(t.TempDir(), "no-git"), Env: os.Environ}, Ops: &ops}
	for _, tc := range []struct{ name, fetch, key, push, want string }{
		{"pushurl elsewhere", github, "pushurl", other, "127.0.0.1 "},
		{"second url elsewhere", github, "url", other, "127.0.0.1 "},
		{"pushurl at GitHub", other, "pushurl", github, "localhost secret"},
	} {
		section := "[core]\n\tbare = true\n[remote \"origin\"]\n\turl = " + tc.fetch + "\n\t" + tc.key + " = " + tc.push + "\n"
		if err := os.WriteFile(filepath.Join(h.dir, "config"), []byte(section), 0o644); err != nil {
			t.Fatal(err)
		}
		sent = nil
		if _, err := o.PushMain(context.Background(), h.dir, local, plumbing.ZeroHash); err == nil {
			t.Errorf("%s: the push the server refuses succeeded", tc.name)
		}
		if len(sent) == 0 {
			t.Errorf("%s: the push reached no server", tc.name)
		}
		for _, got := range sent {
			if got != tc.want {
				t.Errorf("%s: the push sent host and token %q, want %q", tc.name, got, tc.want)
			}
		}
	}
}

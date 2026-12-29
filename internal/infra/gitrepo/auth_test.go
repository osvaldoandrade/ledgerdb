package gitrepo

import (
	"testing"

	"github.com/go-git/go-git/v5/plumbing/transport/http"
)

// TestRemoteTokensGoOnlyWhereTheyBelong checks where authForURL sends each
// token of the environment. The tokens used to go to whatever host origin
// named, in clear text over http://: a remote that was mistyped, or changed
// by someone else, received the GitHub token of the CI job.
//
//   - GITHUB_TOKEN and GH_TOKEN go to GitHub alone: github.com and its
//     subdomains, the subdomains of ghe.com, and the hosts GITHUB_SERVER_URL
//     (a URL) and GH_HOST (a host) name, compared without regard to case. A
//     name that only looks like one of them gets nothing.
//   - LEDGERDB_GIT_TOKEN goes to any host over https.
//   - No token goes over http://, except to a loopback address, where it
//     never leaves the machine; and there too a token of GitHub goes only to
//     a host that is GitHub's.
//
// It sets the variables with t.Setenv, which is what authForURL reads, so it
// does not run in parallel.
func TestRemoteTokensGoOnlyWhereTheyBelong(t *testing.T) {
	const own, hub, cli = "own-token", "github-token", "gh-token"
	cases := []struct {
		name string
		env  map[string]string
		url  string
		want string // the token sent; "" for none
	}{
		{"GITHUB_TOKEN to github.com", map[string]string{"GITHUB_TOKEN": hub}, "https://github.com/acme/ledger.git", hub},
		{"GITHUB_TOKEN to a subdomain of github.com", map[string]string{"GITHUB_TOKEN": hub}, "https://Git.GitHub.com/acme/ledger", hub},
		{"GH_TOKEN to a tenant of ghe.com", map[string]string{"GH_TOKEN": cli}, "https://acme.ghe.com/acme/ledger.git", cli},
		{"GITHUB_TOKEN to the server Actions names", map[string]string{"GITHUB_TOKEN": hub, "GITHUB_SERVER_URL": "https://GHES.example.com/"}, "https://ghes.example.com/acme/ledger.git", hub},
		{"GH_TOKEN to the host the CLI names", map[string]string{"GH_TOKEN": cli, "GH_HOST": "ghes.example.com"}, "https://ghes.example.com:8443/acme/ledger.git", cli},
		{"GH_HOST with a port", map[string]string{"GH_TOKEN": cli, "GH_HOST": "ghes.example.com:8443"}, "https://ghes.example.com/acme/ledger.git", cli},

		{"GITHUB_TOKEN to another host", map[string]string{"GITHUB_TOKEN": hub}, "https://gitlab.example.com/acme/ledger.git", ""},
		{"GH_TOKEN to another host", map[string]string{"GH_TOKEN": cli}, "https://example.com/acme/ledger.git", ""},
		{"a host that ends like github.com", map[string]string{"GITHUB_TOKEN": hub}, "https://notgithub.com/acme/ledger.git", ""},
		{"github.com as a subdomain of another host", map[string]string{"GITHUB_TOKEN": hub}, "https://github.com.example.org/acme/ledger.git", ""},
		{"ghe.com itself", map[string]string{"GITHUB_TOKEN": hub}, "https://ghe.com/acme/ledger.git", ""},
		{"a subdomain of the server Actions names", map[string]string{"GITHUB_TOKEN": hub, "GITHUB_SERVER_URL": "https://ghes.example.com"}, "https://evil.ghes.example.com/acme/ledger.git", ""},
		{"a server named by a value that is not a URL", map[string]string{"GITHUB_TOKEN": hub, "GITHUB_SERVER_URL": "://"}, "https://gitlab.example.com/acme/ledger.git", ""},

		{"LEDGERDB_GIT_TOKEN to any https host", map[string]string{"LEDGERDB_GIT_TOKEN": own}, "https://gitlab.example.com/acme/ledger.git", own},
		{"LEDGERDB_GIT_TOKEN before the tokens of GitHub", map[string]string{"LEDGERDB_GIT_TOKEN": own, "GITHUB_TOKEN": hub, "GH_TOKEN": cli}, "https://github.com/acme/ledger.git", own},
		{"only LEDGERDB_GIT_TOKEN leaves for another host", map[string]string{"LEDGERDB_GIT_TOKEN": own, "GITHUB_TOKEN": hub}, "https://gitlab.example.com/acme/ledger.git", own},

		{"no token over http", map[string]string{"LEDGERDB_GIT_TOKEN": own, "GITHUB_TOKEN": hub}, "http://gitlab.example.com/acme/ledger.git", ""},
		{"no token over http to github.com", map[string]string{"GITHUB_TOKEN": hub}, "http://github.com/acme/ledger.git", ""},
		{"http to localhost", map[string]string{"LEDGERDB_GIT_TOKEN": own}, "http://localhost:3000/acme/ledger.git", own},
		{"http to 127.0.0.1", map[string]string{"LEDGERDB_GIT_TOKEN": own}, "http://127.0.0.1:3000/acme/ledger.git", own},
		{"http to another address of the loopback network", map[string]string{"LEDGERDB_GIT_TOKEN": own}, "http://127.8.9.10/acme/ledger.git", own},
		{"http to ::1", map[string]string{"LEDGERDB_GIT_TOKEN": own}, "http://[::1]:3000/acme/ledger.git", own},
		{"a token of GitHub over http to localhost", map[string]string{"GITHUB_TOKEN": hub}, "http://localhost:3000/acme/ledger.git", ""},
		{"a token of GitHub over http to a localhost GH_HOST names", map[string]string{"GH_TOKEN": cli, "GH_HOST": "localhost"}, "http://localhost:3000/acme/ledger.git", cli},
		{"http to a host that starts like localhost", map[string]string{"LEDGERDB_GIT_TOKEN": own}, "http://localhost.example.com/acme/ledger.git", ""},
	}
	variables := []string{"LEDGERDB_GIT_TOKEN", "GITHUB_TOKEN", "GH_TOKEN", "LEDGERDB_GIT_USERNAME", "GITHUB_SERVER_URL", "GH_HOST"}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for _, name := range variables {
				t.Setenv(name, tc.env[name])
			}
			auth, err := authForURL(tc.url)
			if err != nil {
				t.Fatalf("authForURL(%q): %v", tc.url, err)
			}
			got := ""
			if auth != nil {
				basic, ok := auth.(*http.BasicAuth)
				if !ok {
					t.Fatalf("authForURL(%q) = %T, want basic credentials or none", tc.url, auth)
				}
				got = basic.Password
			}
			if got != tc.want {
				t.Fatalf("authForURL(%q) sends the token %q, want %q", tc.url, got, tc.want)
			}
		})
	}
}

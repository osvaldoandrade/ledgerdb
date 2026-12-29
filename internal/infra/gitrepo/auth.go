package gitrepo

import (
	"fmt"
	"net"
	"net/url"
	"os"
	"strings"

	"github.com/go-git/go-git/v5/plumbing/transport"
	"github.com/go-git/go-git/v5/plumbing/transport/http"
)

// The environment variables that give a remote over HTTP its credentials,
// part of the configuration users keep in their shells and CI.
const (
	// envGitUser names the user of the basic authentication; defaultUser
	// when it is unset or blank.
	envGitUser = "LEDGERDB_GIT_USERNAME"
	// envGitToken, envGHToken and envGHCLIToken may hold the token, in this
	// order of precedence: LedgerDB's own, then those GitHub Actions and the
	// GitHub CLI set.
	envGitToken   = "LEDGERDB_GIT_TOKEN"
	envGHToken    = "GITHUB_TOKEN"
	envGHCLIToken = "GH_TOKEN"
	// envGHServer and envGHHost name a GitHub host besides github.com:
	// GitHub Actions sets the first, a URL, on GitHub Enterprise Server, and
	// the GitHub CLI reads the second, a host name.
	envGHServer = "GITHUB_SERVER_URL"
	envGHHost   = "GH_HOST"
	// defaultUser is the user name GitHub expects with a token.
	defaultUser = "x-access-token"
)

// tokenSources are the variables a token is read from, in order of
// precedence. A token of GitHub's own is a credential for GitHub alone, and
// is never offered to another host. Read-only.
var tokenSources = [...]struct {
	name       string
	githubOnly bool
}{
	{envGitToken, false},
	{envGHToken, true},
	{envGHCLIToken, true},
}

// authForURL returns the credentials go-git sends to the remote at rawURL:
// basic authentication with a token of the environment and the user of
// envGitUser, or defaultUser. The token is the first of tokenSources that
// is not blank and may go to the host of rawURL:
//
//   - no token goes over plain http://, where anyone on the path reads it,
//     except to a loopback address (localhost, 127.0.0.0/8, ::1);
//   - envGHToken and envGHCLIToken go only to GitHub: github.com and its
//     subdomains, the subdomains of ghe.com, and the hosts envGHServer and
//     envGHHost name;
//   - envGitToken goes to any host: the user set it for this remote.
//
// Any other URL, a URL no token may go to, and an empty URL get no
// credentials (nil): go-git then uses its defaults, such as the SSH agent,
// and a remote that wants credentials after all is tried again with the git
// binary and the user's credential helpers (systemGitMayRecover).
//
// Guarantees: the token is sent as the environment holds it, blanks
// included; only the test for a blank one trims it. The user name is
// trimmed.
// Errors: "parse remote URL: ..." wrapping go-git's error for a URL it
// cannot read.
// Concurrency: reads the environment only; safe from any goroutine.
// Why the scope: these tokens used to go to whatever host origin named, in
// clear text over http://, so a remote that was mistyped, or changed by
// someone else, received the GitHub token of the CI job.
//
// Time: O(n) | Space: O(n), where n is the length of the URL.
func authForURL(rawURL string) (transport.AuthMethod, error) {
	rawURL = strings.TrimSpace(rawURL)
	if rawURL == "" {
		return nil, nil
	}
	ep, err := transport.NewEndpoint(rawURL)
	if err != nil {
		return nil, fmt.Errorf("parse remote URL: %w", err)
	}
	if ep.Protocol != "https" && (ep.Protocol != "http" || !isLoopbackHost(ep.Host)) {
		return nil, nil
	}

	token := ""
	for _, source := range tokenSources {
		value := os.Getenv(source.name)
		if strings.TrimSpace(value) != "" && (!source.githubOnly || isGitHubHost(ep.Host)) {
			token = value
			break
		}
	}
	if token == "" {
		return nil, nil
	}
	user := strings.TrimSpace(os.Getenv(envGitUser))
	if user == "" {
		user = defaultUser
	}
	return &http.BasicAuth{Username: user, Password: token}, nil
}

// isLoopbackHost reports whether host names this machine: "localhost", in
// any case, or an address of 127.0.0.0/8 or ::1, with or without the
// brackets go-git keeps around an IPv6 address. What is sent there never
// leaves the machine, so plain HTTP exposes nothing.
//
// Time: O(n) | Space: O(1), where n is len(host).
func isLoopbackHost(host string) bool {
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(strings.Trim(host, "[]"))
	return ip != nil && ip.IsLoopback()
}

// isGitHubHost reports whether host is GitHub's, so that a token GitHub
// issued may be sent to it: github.com or one of its subdomains, a
// subdomain of ghe.com (GitHub Enterprise Cloud with data residency), or
// the host that envGHServer or envGHHost names (GitHub Enterprise Server),
// compared without regard to case. There is no other way to name a host: a
// token for a server of one's own goes in envGitToken.
//
// Concurrency: reads the environment only.
//
// Time: O(n) | Space: O(n), where n is the length of the names compared.
func isGitHubHost(host string) bool {
	host = strings.ToLower(host)
	if host == "github.com" || strings.HasSuffix(host, ".github.com") || strings.HasSuffix(host, ".ghe.com") {
		return true
	}
	for _, name := range [...]string{envGHServer, envGHHost} {
		if named := hostOf(os.Getenv(name)); named != "" && named == host {
			return true
		}
	}
	return false
}

// hostOf returns the host name, in lower case and without a port, of value:
// a URL ("https://github.example.com/") or a bare host
// ("github.example.com", "github.example.com:8443"). It returns "" for a
// blank value and for one that does not read as either.
//
// Time: O(n) | Space: O(n), where n is len(value).
func hostOf(value string) string {
	value = strings.TrimSpace(value)
	if value == "" {
		return ""
	}
	if !strings.Contains(value, "://") {
		value = "https://" + value
	}
	parsed, err := url.Parse(value)
	if err != nil {
		return ""
	}
	return strings.ToLower(parsed.Hostname())
}

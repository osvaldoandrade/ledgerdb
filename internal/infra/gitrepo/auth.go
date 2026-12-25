package gitrepo

import (
	"fmt"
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
	// defaultUser is the user name GitHub expects with a token.
	defaultUser = "x-access-token"
)

// authForURL returns the credentials go-git sends to the remote at rawURL:
// for http:// and https:// URLs, basic authentication with the first
// non-blank token of the environment (envGitToken, envGHToken, envGHCLIToken)
// and the user of envGitUser, or defaultUser. Any other URL, an http one
// without a token, and an empty URL get none (nil): go-git then uses its
// defaults, such as the SSH agent.
//
// Guarantees: the token is sent as the environment holds it, blanks
// included; only the test for a blank one trims it. The user name is
// trimmed.
// Errors: "parse remote URL: ..." wrapping go-git's error for a URL it
// cannot read.
// Concurrency: reads the environment only; safe from any goroutine.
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
	if ep.Protocol != "http" && ep.Protocol != "https" {
		return nil, nil
	}

	token := ""
	for _, name := range [...]string{envGitToken, envGHToken, envGHCLIToken} {
		if value := os.Getenv(name); strings.TrimSpace(value) != "" {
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

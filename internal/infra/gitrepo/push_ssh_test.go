package gitrepo

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing/transport"
	gitssh "github.com/go-git/go-git/v5/plumbing/transport/ssh"
	"golang.org/x/crypto/ssh"
	"golang.org/x/crypto/ssh/knownhosts"
)

// The errors go-git returns from real SSH handshakes, against an in-process
// server that accepts no key, are the ones systemGitMayRecover hands to git:
// its typed checks survive the wrapping of x/crypto and go-git. go-git reads
// the known hosts files from SSH_KNOWN_HOSTS, as it does in production.
func TestSystemGitMayRecoverGoGitSSHFailures(t *testing.T) {
	hostKey := sshTestSigner(t)
	addr := sshTestServer(t, hostKey, nil)
	// A server that offers only a cipher x/crypto leaves out by default, as
	// old servers do.
	oldAddr := sshTestServer(t, hostKey, []string{ssh.InsecureCipherAES128CBC})
	closed, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	closedAddr := closed.Addr().String()
	_ = closed.Close()

	knownHost := func(addr string, key ssh.PublicKey) string {
		return knownhosts.Line([]string{knownhosts.Normalize(addr)}, key) + "\n"
	}
	withKey := func() transport.AuthMethod { return &gitssh.PublicKeys{User: "git", Signer: sshTestSigner(t)} }
	cases := []struct {
		name       string
		addr       string
		knownHosts string // "" for no known_hosts file at all
		auth       transport.AuthMethod
		unixOnly   bool
		want       bool
	}{
		{name: "host key unknown", addr: addr, knownHosts: knownHost("127.0.0.1:1", hostKey.PublicKey()), auth: withKey(), want: true},
		{name: "host key changed", addr: addr, knownHosts: knownHost(addr, sshTestSigner(t).PublicKey()), auth: withKey(), want: true},
		{name: "no known_hosts file", addr: addr, auth: withKey(), want: true},
		{name: "key not accepted", addr: addr, knownHosts: knownHost(addr, hostKey.PublicKey()), auth: withKey(), want: true},
		{name: "no common cipher", addr: oldAddr, knownHosts: knownHost(oldAddr, hostKey.PublicKey()), auth: withKey(), want: true},
		// No auth method: go-git asks the SSH agent, and there is none. On
		// Windows go-git looks for Pageant or the OpenSSH agent service
		// instead, which a machine may run.
		{name: "no agent", addr: addr, knownHosts: knownHost(addr, hostKey.PublicKey()), unixOnly: true, want: true},
		{name: "connection refused", addr: closedAddr, knownHosts: knownHost(closedAddr, hostKey.PublicKey()), auth: withKey(), want: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if tc.unixOnly && runtime.GOOS == "windows" {
				t.Skip("go-git looks for Pageant or the OpenSSH agent service on Windows")
			}
			dir := t.TempDir()
			knownHostsPath := filepath.Join(dir, "known_hosts")
			if tc.knownHosts != "" {
				if err := os.WriteFile(knownHostsPath, []byte(tc.knownHosts), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			t.Setenv("SSH_KNOWN_HOSTS", knownHostsPath)
			t.Setenv("SSH_AUTH_SOCK", "")

			_, err := git.PlainCloneContext(context.Background(), filepath.Join(dir, "clone"), true, &git.CloneOptions{
				URL:  "ssh://git@" + tc.addr + "/ledger.git",
				Auth: tc.auth,
			})
			if err == nil {
				t.Fatal("clone succeeded")
			}
			t.Logf("go-git: %v", err)
			if got := systemGitMayRecover(err); got != tc.want {
				t.Fatalf("systemGitMayRecover(%q) = %t, want %t", err, got, tc.want)
			}
		})
	}
}

// sshTestServer serves SSH on a loopback port until the test ends, and
// accepts no client key. ciphers, when set, are the only ones it offers.
//
// It returns the listening address. The accept loop runs on a goroutine of
// its own, which ends when the cleanup closes the listener; each connection
// gets a goroutine that ends with its (always failed) handshake. Fails the
// test when it cannot listen.
//
// Time: O(1) | Space: O(1), plus one goroutine per open connection.
func sshTestServer(t *testing.T, hostKey ssh.Signer, ciphers []string) string {
	t.Helper()
	config := &ssh.ServerConfig{
		Config: ssh.Config{Ciphers: ciphers},
		PublicKeyCallback: func(ssh.ConnMetadata, ssh.PublicKey) (*ssh.Permissions, error) {
			return nil, os.ErrPermission
		},
	}
	config.AddHostKey(hostKey)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go func() {
				// Every handshake fails: the client refuses the host key or
				// the cipher, or the server refuses the client's key.
				_, _, _, _ = ssh.NewServerConn(conn, config)
				_ = conn.Close()
			}()
		}
	}()
	return listener.Addr().String()
}

// sshTestSigner returns a new ed25519 key as an SSH signer, for a host key
// or a client key. Fails the test when the key cannot be made.
//
// Time: O(1) | Space: O(1): 32 bytes read from crypto/rand.
func sshTestSigner(t *testing.T) ssh.Signer {
	t.Helper()
	_, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	signer, err := ssh.NewSignerFromKey(key)
	if err != nil {
		t.Fatal(err)
	}
	return signer
}

package domain

// RepoStatus is what `ledgerdb status` reports about a repository: where it
// is, whether it is bare, the commit main points to and its manifest.
//
// Invariants: HeadHash is a full hexadecimal commit hash when HasHead is
// true and empty otherwise; Manifest is the parsed db.yaml when HasManifest
// is true and the zero value otherwise. Path is the repository path the
// status service is bound to, which the driver resolved; the store leaves it
// empty.
// Concurrency: a plain value, read-only once returned; safe to share.
type RepoStatus struct {
	Path        string
	IsBare      bool
	HasHead     bool
	HeadHash    string
	HasManifest bool
	Manifest    Manifest
}

// Package stats holds the two read-only reports an operator asks of a
// repository: Service, behind `ledgerdb stats`, sums it up (disk use, git
// objects, the manifest, per collection the number of documents, their chain
// depth and last write, and how far main is from origin's main); DiffService,
// behind `ledgerdb diff`, lists per collection the documents added, changed
// and removed between two refs.
//
// Invariants: both only read, through the stores of ports.go, which the git
// adapter (internal/infra/gitrepo) implements, and the decoder of a
// chain.Codecs (the TxV3 codec); they write
// nothing and take no lock of their own. Each asks its ports in a fixed
// order, returns their errors unchanged and its own sentinels (errors.go)
// unwrapped, so the CLI prints the adapter's text and maps the sentinels to
// exit codes. The characterization tests pin the figures, the order of the
// calls and the errors.
//
// Each service is bound to one repository, the path its constructor takes
// first, which the driver resolved; its store is bound to the same
// repository, so no port method takes a repository path, and a blank path is
// refused (domain.ErrRepoPathRequired) before the store is reached.
//
// Concurrency: a service holds only its repository path and the ports it was
// built with and never changes them, so it is safe for concurrent use
// whenever its ports are. The results are plain values, safe to share once
// returned.
//
// Why they read git rather than the SQLite sidecar: the sidecar is optional
// and only as fresh as its last sync, while these reports must be exact for
// any repository and, for diff, for any ref. Neither is on the read or write
// path of a document, so their cost (see each method) slows no other
// operation.
package stats

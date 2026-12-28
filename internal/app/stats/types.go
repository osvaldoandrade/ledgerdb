package stats

import "github.com/osvaldoandrade/ledgerdb/internal/domain"

// CountObjects is what `git count-objects -v` reports about the object
// store, as the git adapter parses it: a figure git leaves out, or prints as
// something other than an integer, is zero.
//
// Invariants: the units differ, as git's own do: SizeBytes is in bytes (git
// prints KiB; the adapter multiplies by 1024), SizePackKB in KiB as git
// prints it. The CLI relies on both units.
type CountObjects struct {
	LooseObjects int64 // objects stored one file each ("count")
	PackCount    int64 // pack files ("packs")
	SizeBytes    int64 // disk space of the loose objects ("size")
	SizePackKB   int64 // disk space of the packs ("size-pack")
}

// CollectionStat holds the figures of one collection.
//
// Invariants: DocCount counts every stream of the collection. The other
// figures come from the sampled streams that have tx files, SampledStreams
// of them: AvgChainDepth is their mean number of tx files and MaxChainDepth
// the largest (both 0 without such a stream), LastTimestamp the greatest
// timestamp, in Unix nanoseconds, of their tx files that decode (0 when none
// does).
type CollectionStat struct {
	Name           string
	DocCount       int
	LastTimestamp  int64
	AvgChainDepth  float64
	MaxChainDepth  int
	SampledStreams int
}

// Result is the summary `ledgerdb stats` prints.
//
// Invariants: RepoPath is the repository path the service is bound to,
// which the driver resolved to an absolute path; Manifest, HasManifest,
// HasHead and HeadHash are the store's status as loaded; Collections is
// sorted by name and never nil; Ahead and Behind count the commits of the
// local main that origin's main lacks and the reverse, both zero when either
// branch is missing. HasRemote is always true (see Service.Stats).
type Result struct {
	RepoPath     string
	Manifest     domain.Manifest
	HasManifest  bool
	HasHead      bool
	HeadHash     string
	DiskBytes    int64
	CountObjects CountObjects
	Collections  []CollectionStat
	Ahead        int
	Behind       int
	HasRemote    bool
}

// TxRecord is what a diff needs of one stored transaction: the document it
// writes, its operation, its hash (the lower-case hex SHA-256 of its TxV3
// bytes) and its timestamp in Unix nanoseconds. The git adapter builds it.
type TxRecord struct {
	Collection string
	DocID      string
	Op         domain.TxOp
	TxHash     string
	Timestamp  int64
}

// DiffEntry is one document that differs between the two refs of a diff;
// the list it is in (Added, Changed or Removed) says how.
type DiffEntry struct {
	Collection string
	DocID      string
	FromHash   string // newest tx of the document at refA; "" when added
	ToHash     string // newest tx at refB: a tombstone's for a deletion; "" when refB lacks the document
}

// DiffCollectionSummary is the diff of one collection.
//
// Invariants: AddedTotal, ChangedAll and RemovedAll count every document of
// their kind. Added, Changed and Removed list at most DiffOptions.Limit
// documents each (all of them for a zero limit), sorted by DocID, and are
// nil when empty. Which documents a capped list holds is not determined
// (see DiffService.Diff).
type DiffCollectionSummary struct {
	Collection string
	Added      []DiffEntry
	Changed    []DiffEntry
	Removed    []DiffEntry
	AddedTotal int
	ChangedAll int
	RemovedAll int
}

// DiffResult is the report `ledgerdb diff` prints.
//
// Invariants: RefA and RefB are the refs as given, trimmed; HashA and HashB
// the commits they resolve to ("" for an empty side); Collections is sorted
// by name and never nil; Limit is DiffOptions.Limit, echoed.
type DiffResult struct {
	RefA        string
	RefB        string
	HashA       string
	HashB       string
	Collections []DiffCollectionSummary
	Limit       int
}

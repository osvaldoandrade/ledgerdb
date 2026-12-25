package domain

const (
	StreamHeadFile = "HEAD"
	TxDirName      = "tx"
	TxFileExt      = ".txpb"
	TxCompactFile  = "current" + TxFileExt
)

// Files LedgerDB keeps in the git directory of a repository, outside git
// history: `git clone` carries none of them, so readers must cope with their
// absence. Their names are part of the on-disk format.
const (
	// ManifestFileName is the repository manifest (layout, history mode,
	// applied migrations).
	ManifestFileName = "db.yaml"
	// MaintenanceRecordFile records the outcome of the last `maintenance
	// run`; `doctor` reads it.
	MaintenanceRecordFile = "ledgerdb-maintenance.json"
	// RepoLockFile is the advisory lock. Writers hold it shared; maintenance
	// (gc, repack, prune, restore, truncate) holds it exclusively, so pruning
	// never races an in-flight write.
	RepoLockFile = "ledgerdb.lock"
)

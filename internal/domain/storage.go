package domain

// StreamDirPrefix starts the name of every document directory, under
// documents/<collection>/ (its stream) and state/<collection>/ (its current
// state): DOC_ followed by the 64 hexadecimal digits of HDSHash. Readers tell
// a document directory from the fan-out directories of the sharded layout by
// it, so it is part of the format on disk.
const StreamDirPrefix = "DOC_"

// Names inside the directory of a document, under documents/ (its stream)
// and under state/ (its current state). They are the format on disk: every
// document already written is read through them.
const (
	// StreamHeadFile names the newest transaction of the directory: it holds
	// that file's path relative to the directory and a line feed,
	// "tx/<name>\n".
	StreamHeadFile = "HEAD"
	// TxDirName is the subdirectory that holds the transaction files.
	TxDirName = "tx"
	// TxFileExt ends the name of every transaction file, an encoded TxV3
	// message. In a stream of the append mode the name is
	// <unix nanoseconds>_<TxOp.String()>.txpb.
	TxFileExt = ".txpb"
	// TxCompactFile is the single transaction of a state directory and of a
	// stream in the amend mode.
	TxCompactFile = "current" + TxFileExt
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

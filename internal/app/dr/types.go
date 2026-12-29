package dr

import (
	"errors"
	"time"

	integrityapp "github.com/osvaldoandrade/ledgerdb/internal/app/integrity"
)

// The format versions of a backup archive. Restore reads every version from
// BackupFormatV1 to BackupFormatVersion (see archiveFormats).
const (
	// BackupFormatVersion is the archive layout written by this version. It
	// is bumped whenever the layout changes; restore accepts every version
	// from BackupFormatV1 up to it.
	//
	//	v1: backup.json (first), repo.bundle, db.yaml, sidecar/<file>.
	//	    Only the bundle is covered by a hash.
	//	v2: repo.bundle, repo/db.yaml, repo/collections/**, repo/migrations/**,
	//	    sidecar/<file> (a VACUUM INTO snapshot) and backup.json LAST. The
	//	    manifest lists every other entry with its size and sha256, computed
	//	    from the exact bytes written to the archive.
	BackupFormatVersion = 2

	// BackupFormatV1 is the legacy layout. Archives written by ledgerdb <=
	// 0.2.x use it and remain restorable.
	BackupFormatV1 = 1
)

// The names of the entries of a backup archive. They are the format on disk:
// archives written by earlier releases depend on them.
const (
	// BackupManifestName is the metadata file embedded inside the backup
	// tarball: the first entry of a v1 archive, the last of a v2 one.
	BackupManifestName = "backup.json"

	// BackupBundleName is the git bundle stored inside the backup tarball.
	BackupBundleName = "repo.bundle"

	// BackupRepoManifestName is where v1 archives stored the copy of db.yaml.
	BackupRepoManifestName = "db.yaml"

	// BackupRepoDir prefixes, in v2 archives, the repository files git does
	// not track: repo/db.yaml, repo/collections/... and repo/migrations/...
	BackupRepoDir = "repo"

	// SidecarDirName is the directory inside the tarball that holds optional
	// sidecar artifacts (currently the SQLite index). Restore checks them and
	// never restores them: the index is rebuilt from the repository.
	SidecarDirName = "sidecar"
)

// The errors of the package a caller can match with errors.Is. The CLI maps
// each one to an exit code and prints its text, so both are behaviour.
var (
	// ErrInvalidBackup is returned when a backup tarball fails structural or
	// checksum validation, or when restore is given no input path. The reason
	// follows the sentinel's text; nothing has been written to the target.
	ErrInvalidBackup = errors.New("invalid backup archive")

	// ErrIntegrityFailed is returned when the post-restore integrity verify
	// reports any issues; the result returned beside it lists them.
	ErrIntegrityFailed = errors.New("restored repository failed integrity verification")

	// ErrSidecarPathRequired is returned when a sidecar is requested without
	// the path of the SQLite database to snapshot.
	ErrSidecarPathRequired = errors.New("including the sidecar requires its path (--sidecar-path)")

	// ErrTruncateThresholdRequired is returned when --before is empty.
	ErrTruncateThresholdRequired = errors.New("truncate threshold is required (--before)")

	// ErrTruncateConfirmation is returned when truncate is invoked without
	// --yes and outside of dry-run mode.
	ErrTruncateConfirmation = errors.New("truncate records a plan and safety branches (no data is removed); pass --yes to confirm or --dry-run to preview")

	// ErrInvalidThreshold is returned when --before cannot be parsed, and,
	// as it always has been, for an invalid collection name.
	ErrInvalidThreshold = errors.New("invalid truncate threshold")
)

// BackupOptions controls BackupService.Backup.
type BackupOptions struct {
	// OutputPath is where the archive is written, blanks around it ignored;
	// a relative path is resolved against the working directory, and missing
	// directories are created. Blank means ledgerdb-backup-<UTC time to the
	// second>.tar.gz in the working directory.
	OutputPath string
	// IncludeSidecar adds a consistent snapshot of the SQLite sidecar at
	// SidecarPath to the archive.
	IncludeSidecar bool
	// SidecarPath is the path to the SQLite index, blanks around it ignored;
	// required with IncludeSidecar (ErrSidecarPathRequired), unused without.
	SidecarPath string
	// LedgerDBVersion overrides the version recorded in backup.json (tests).
	// It defaults to the version the service was built with, which the
	// composition root sets to the version of the running binary.
	LedgerDBVersion string
}

// BackupResult summarises a completed backup.
type BackupResult struct {
	// OutputPath is the absolute path of the archive.
	OutputPath string `json:"output_path"`
	// BundleSize is the size of repo.bundle as archived.
	BundleSize int64 `json:"bundle_size"`
	// BundleHash is the hex sha256 of repo.bundle as archived.
	BundleHash string `json:"bundle_hash"`
	// CreatedAt is the time of the backup in UTC, as backup.json records it.
	CreatedAt time.Time `json:"created_at"`
	// IncludesSidecar reports that the archive holds a sidecar snapshot.
	IncludesSidecar bool `json:"includes_sidecar"`
	// FormatVersion is the layout written: BackupFormatVersion.
	FormatVersion int `json:"format_version"`
	// Files is the number of archived files, each recorded with its sha256
	// in backup.json (the manifest itself is not counted).
	Files int `json:"files"`
	// LedgerDBVersion is the version backup.json records.
	LedgerDBVersion string `json:"ledgerdb_version"`
}

// BackupFile records one archived file in a v2 manifest: the JSON form of
// its fields is the format on disk.
type BackupFile struct {
	// Name is the slash-separated entry name.
	Name string `json:"name"`
	// Size is the number of bytes of the entry.
	Size int64 `json:"size"`
	// SHA256 is the hex sha256 of the entry's bytes.
	SHA256 string `json:"sha256"`
}

// BackupManifest is the JSON document stored inside the archive as
// backup.json; the JSON form of its fields is the format on disk.
type BackupManifest struct {
	// FormatVersion is the layout of the archive; zero is refused.
	FormatVersion int `json:"format_version"`
	// CreatedAt is the time of the backup, in UTC.
	CreatedAt time.Time `json:"created_at"`
	// SourceRepoPath is the path of the repository backed up: the one the
	// backup service is bound to, which the driver resolved to an absolute
	// path.
	SourceRepoPath string `json:"source_repo_path"`
	// BundleHash is the hex sha256 of repo.bundle; restore compares it with
	// the bundle it reads: always in a v1 archive, where it is the only hash,
	// and when it is set in a v2 one.
	BundleHash string `json:"bundle_hash"`
	// BundleSize is the size of repo.bundle; a v1 restore checks it unless
	// it is zero.
	BundleSize int64 `json:"bundle_size"`
	// LedgerDBVersion is the version of ledgerdb that wrote the archive.
	LedgerDBVersion string `json:"ledgerdb_version"`
	// IncludesSidecar reports that the archive holds a sidecar snapshot.
	IncludesSidecar bool `json:"includes_sidecar"`
	// Files lists every archive entry except backup.json (v2 and later).
	Files []BackupFile `json:"files,omitempty"`
}

// RestoreOptions controls how a backup tarball is unpacked.
type RestoreOptions struct {
	// InputPath is the archive, blanks around it ignored and relative to the
	// working directory; required (ErrInvalidBackup).
	InputPath string
	// TargetPath is the directory to restore into, absent or empty, blanks
	// around it ignored and relative to the working directory. Blank means
	// restored-<UTC time to the second> in the working directory.
	TargetPath string
	// SkipVerify skips the deep integrity verify of the restored repository.
	SkipVerify bool
}

// RestoreResult summarises a restore.
type RestoreResult struct {
	// TargetPath is the absolute path of the restored repository.
	TargetPath string `json:"target_path"`
	// Streams is the number of streams the integrity verify checked.
	Streams int `json:"streams"`
	// IntegrityValid is the number of them without issue.
	IntegrityValid int `json:"integrity_valid"`
	// IntegritySkipped reports that the verify was skipped (SkipVerify).
	IntegritySkipped bool `json:"integrity_skipped"`
	// BundleHash is the hex sha256 of repo.bundle as read from the archive.
	BundleHash string `json:"bundle_hash"`
	// FormatVersion is the layout of the archive.
	FormatVersion int `json:"format_version"`
	// VerifiedFiles is the number of archive entries whose sha256 was checked
	// (only the bundle for v1 archives).
	VerifiedFiles int `json:"verified_files"`
	// RestoredFiles lists the repository files written next to the git data,
	// slash-separated and relative to the target (db.yaml, collections/...).
	RestoredFiles []string `json:"restored_files,omitempty"`
	// SidecarInBackup reports that the archive carries a SQLite sidecar. It
	// is never restored: the index is rebuilt from the repository.
	SidecarInBackup bool `json:"sidecar_in_backup"`
	// BackupCreatedAt and BackupLedgerDBVersion come from backup.json.
	BackupCreatedAt       time.Time `json:"backup_created_at"`
	BackupLedgerDBVersion string    `json:"backup_ledgerdb_version,omitempty"`
	// Issues lists what the integrity verify found, ordered by stream path.
	Issues []integrityapp.Issue `json:"issues,omitempty"`
}

// BackupVerifyResult is the report of VerifyBackup: what Restore reports of
// the archive and of the repository it restored into a temporary directory.
type BackupVerifyResult struct {
	// InputPath is the absolute path of the archive.
	InputPath string `json:"input_path"`
	// Valid reports that the archive restores and the restored repository
	// passes the deep integrity verify.
	Valid bool `json:"valid"`
	// FormatVersion is the layout of the archive.
	FormatVersion int `json:"format_version"`
	// CreatedAt and LedgerDBVersion come from backup.json.
	CreatedAt       time.Time `json:"created_at"`
	LedgerDBVersion string    `json:"ledgerdb_version,omitempty"`
	// BundleHash is the hex sha256 of repo.bundle as read from the archive.
	BundleHash string `json:"bundle_hash"`
	// VerifiedFiles is the number of entries whose sha256 was checked.
	VerifiedFiles int `json:"verified_files"`
	// RestoredFiles is the number of repository files restored.
	RestoredFiles int `json:"restored_files"`
	// IncludesSidecar reports that the archive carries a SQLite sidecar.
	IncludesSidecar bool `json:"includes_sidecar"`
	// Streams and IntegrityValid count the streams verified and the valid
	// ones.
	Streams        int `json:"streams"`
	IntegrityValid int `json:"integrity_valid"`
	// Issues lists what the integrity verify found.
	Issues []integrityapp.Issue `json:"issues,omitempty"`
}

// TruncateOptions controls history truncation.
type TruncateOptions struct {
	// Before is the threshold (--before): a Unix time in seconds,
	// milliseconds, microseconds or nanoseconds, told apart by magnitude, an
	// RFC 3339 time or date, or a transaction id.
	Before string
	// Collection limits the plan to one collection; blank plans them all.
	Collection string
	// DryRun plans without recording anything.
	DryRun bool
	// Yes confirms recording the plan; required outside a dry run.
	Yes bool
}

// TruncatePlan describes what a history truncation would do. Truncate
// records it (see TruncateExecution); no transaction is removed.
type TruncatePlan struct {
	// ThresholdTimestamp is the threshold in Unix nanoseconds, zero when it
	// is a transaction id.
	ThresholdTimestamp int64
	// ThresholdTxID is the threshold transaction id, empty when it is a time.
	ThresholdTxID string
	// Collection is the collection the plan is limited to, or empty.
	Collection string
	// Streams lists the streams that would drop transactions, by path.
	Streams []TruncateStreamPlan
}

// TruncateStreamPlan describes the action for a single stream.
type TruncateStreamPlan struct {
	// StreamPath is the path of the stream.
	StreamPath string
	// KeptTx counts the transactions kept: from the oldest one at or after
	// the threshold to the head, and at least the head.
	KeptTx int
	// DroppedTx counts the transactions a future history rewrite would drop.
	DroppedTx int
	// NewBaseHash is the hash of the first kept transaction when it carries
	// the whole document, the base a rewrite could start from; empty when a
	// base snapshot would have to be synthesised.
	NewBaseHash string
}

// TruncateExecution describes what truncate recorded. History is NOT
// rewritten and no data is removed: BackupBranch points at main as it was,
// and NewBranch holds a commit (PlanCommit, same tree as main) whose message
// records the plan for an operator or a future compaction to act on.
type TruncateExecution struct {
	// BackupBranch is the full name of the safety branch, e.g.
	// refs/heads/ledgerdb-backup-pretruncate-<utc>.
	BackupBranch string
	// NewBranch is the full name of the branch of the plan, e.g.
	// refs/heads/ledgerdb-truncated-<utc>.
	NewBranch string
	// PlanCommit is the commit recording the plan; empty when the git binary
	// was unavailable and NewBranch simply points at main.
	PlanCommit string
}

// TruncateResult is what is returned to the CLI.
type TruncateResult struct {
	// Plan is the plan, recorded unless DryRun.
	Plan TruncatePlan `json:"plan"`
	// Execution says where the plan was recorded; nil in a dry run.
	Execution *TruncateExecution `json:"execution,omitempty"`
	// DryRun echoes TruncateOptions.DryRun.
	DryRun bool `json:"dry_run"`
}

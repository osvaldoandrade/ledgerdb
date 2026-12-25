package dr

import (
	"errors"
	"time"

	integrityapp "github.com/osvaldoandrade/ledgerdb/internal/app/integrity"
)

// BackupFormatVersion is the archive layout written by this version. It is
// bumped whenever the layout changes; restore accepts every version from
// BackupFormatV1 up to it.
//
//	v1: backup.json (first), repo.bundle, db.yaml, sidecar/<file>.
//	    Only the bundle is covered by a hash.
//	v2: repo.bundle, repo/db.yaml, repo/collections/**, repo/migrations/**,
//	    sidecar/<file> (a VACUUM INTO snapshot) and backup.json LAST. The
//	    manifest lists every other entry with its size and sha256, computed
//	    from the exact bytes written to the archive.
const BackupFormatVersion = 2

// BackupFormatV1 is the legacy layout. Archives written by ledgerdb <= 0.2.x
// use it and remain restorable.
const BackupFormatV1 = 1

// BackupManifestName is the metadata file embedded inside the backup tarball.
const BackupManifestName = "backup.json"

// BackupBundleName is the git bundle stored inside the backup tarball.
const BackupBundleName = "repo.bundle"

// BackupRepoManifestName is where v1 archives stored the copy of db.yaml.
const BackupRepoManifestName = "db.yaml"

// BackupRepoDir prefixes, in v2 archives, the repository files git does not
// track: repo/db.yaml, repo/collections/... and repo/migrations/...
const BackupRepoDir = "repo"

// SidecarDirName is the directory inside the tarball that holds optional
// sidecar artifacts (currently the SQLite index).
const SidecarDirName = "sidecar"

// ErrInvalidBackup is returned when a backup tarball fails structural or
// checksum validation.
var ErrInvalidBackup = errors.New("invalid backup archive")

// ErrIntegrityFailed is returned when the post-restore integrity verify
// reports any issues.
var ErrIntegrityFailed = errors.New("restored repository failed integrity verification")

// ErrSidecarPathRequired is returned when a sidecar is requested without the
// path of the SQLite database to snapshot.
var ErrSidecarPathRequired = errors.New("including the sidecar requires its path (--sidecar-path)")

// ErrTruncateThresholdRequired is returned when --before is empty.
var ErrTruncateThresholdRequired = errors.New("truncate threshold is required (--before)")

// ErrTruncateConfirmation is returned when truncate is invoked without --yes
// and outside of dry-run mode.
var ErrTruncateConfirmation = errors.New("truncate records a plan and safety branches (no data is removed); pass --yes to confirm or --dry-run to preview")

// ErrInvalidThreshold is returned when --before cannot be parsed.
var ErrInvalidThreshold = errors.New("invalid truncate threshold")

// BackupOptions controls the produced tarball.
type BackupOptions struct {
	OutputPath     string
	IncludeSidecar bool
	SidecarPath    string // path to the SQLite index; required with IncludeSidecar
	// LedgerDBVersion overrides the version recorded in backup.json (tests).
	// It defaults to the version the service was built with, which the
	// composition root sets to the version of the running binary.
	LedgerDBVersion string
}

// BackupResult summarises a completed backup.
type BackupResult struct {
	OutputPath      string    `json:"output_path"`
	BundleSize      int64     `json:"bundle_size"`
	BundleHash      string    `json:"bundle_hash"`
	CreatedAt       time.Time `json:"created_at"`
	IncludesSidecar bool      `json:"includes_sidecar"`
	FormatVersion   int       `json:"format_version"`
	// Files is the number of archived files, each recorded with its sha256
	// in backup.json (the manifest itself is not counted).
	Files           int    `json:"files"`
	LedgerDBVersion string `json:"ledgerdb_version"`
}

// BackupFile records one archived file in a v2 manifest.
type BackupFile struct {
	Name   string `json:"name"`
	Size   int64  `json:"size"`
	SHA256 string `json:"sha256"`
}

// BackupManifest is the JSON document stored inside the archive.
type BackupManifest struct {
	FormatVersion   int       `json:"format_version"`
	CreatedAt       time.Time `json:"created_at"`
	SourceRepoPath  string    `json:"source_repo_path"`
	BundleHash      string    `json:"bundle_hash"`
	BundleSize      int64     `json:"bundle_size"`
	LedgerDBVersion string    `json:"ledgerdb_version"`
	IncludesSidecar bool      `json:"includes_sidecar"`
	// Files lists every archive entry except backup.json (v2 and later).
	Files []BackupFile `json:"files,omitempty"`
}

// RestoreOptions controls how a backup tarball is unpacked.
type RestoreOptions struct {
	InputPath  string
	TargetPath string
	SkipVerify bool
}

// RestoreResult summarises a restore.
type RestoreResult struct {
	TargetPath       string `json:"target_path"`
	Streams          int    `json:"streams"`
	IntegrityValid   int    `json:"integrity_valid"`
	IntegritySkipped bool   `json:"integrity_skipped"`
	BundleHash       string `json:"bundle_hash"`
	FormatVersion    int    `json:"format_version"`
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
	BackupCreatedAt       time.Time            `json:"backup_created_at"`
	BackupLedgerDBVersion string               `json:"backup_ledgerdb_version,omitempty"`
	Issues                []integrityapp.Issue `json:"issues,omitempty"`
}

// BackupVerifyResult is the report of VerifyBackup.
type BackupVerifyResult struct {
	InputPath       string               `json:"input_path"`
	Valid           bool                 `json:"valid"`
	FormatVersion   int                  `json:"format_version"`
	CreatedAt       time.Time            `json:"created_at"`
	LedgerDBVersion string               `json:"ledgerdb_version,omitempty"`
	BundleHash      string               `json:"bundle_hash"`
	VerifiedFiles   int                  `json:"verified_files"`
	RestoredFiles   int                  `json:"restored_files"`
	IncludesSidecar bool                 `json:"includes_sidecar"`
	Streams         int                  `json:"streams"`
	IntegrityValid  int                  `json:"integrity_valid"`
	Issues          []integrityapp.Issue `json:"issues,omitempty"`
}

// TruncateOptions controls history truncation.
type TruncateOptions struct {
	Before     string
	Collection string
	DryRun     bool
	Yes        bool
}

// TruncatePlan describes what a history truncation would do. Truncate
// records it (see TruncateExecution); no transaction is removed.
type TruncatePlan struct {
	ThresholdTimestamp int64
	ThresholdTxID      string
	Collection         string
	Streams            []TruncateStreamPlan
}

// TruncateStreamPlan describes the action for a single stream.
type TruncateStreamPlan struct {
	StreamPath  string
	KeptTx      int
	DroppedTx   int    // transactions a future history rewrite would drop
	NewBaseHash string // hash of the synthesised base snapshot tx (if any)
}

// TruncateExecution describes what truncate recorded. History is NOT
// rewritten and no data is removed: BackupBranch points at main as it was,
// and NewBranch holds a commit (PlanCommit, same tree as main) whose message
// records the plan for an operator or a future compaction to act on.
type TruncateExecution struct {
	BackupBranch string
	NewBranch    string
	// PlanCommit is the commit recording the plan; empty when the git binary
	// was unavailable and NewBranch simply points at main.
	PlanCommit string
}

// TruncateResult is what is returned to the CLI.
type TruncateResult struct {
	Plan      TruncatePlan       `json:"plan"`
	Execution *TruncateExecution `json:"execution,omitempty"`
	DryRun    bool               `json:"dry_run"`
}

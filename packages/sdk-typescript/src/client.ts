import { execFile, spawn, type ChildProcess } from "node:child_process";
import fs from "node:fs";
import path from "node:path";
import { ResidentProcess, type ServeResponse } from "./resident";

export type IndexMode = "history" | "state";

export interface IndexConfig {
  dbPath?: string;
  mode?: IndexMode;
  intervalMs?: number;
  jitterMs?: number;
  batchCommits?: number;
  fast?: boolean;
  fetch?: boolean;
  onlyChanges?: boolean;
}

/**
 * Resident mode runs `ledgerdb serve --stdio` once per client and sends every
 * command to it, so the repository and its pack indexes are loaded once
 * instead of once per call. Binaries without `serve` are detected and the
 * client falls back to one process per call.
 */
export interface ResidentConfig {
  /** Default true (unless LEDGERDB_RESIDENT=0 is set in the environment). */
  enabled?: boolean;
  /** Keep `index.dbPath` at main after every write (`serve --index-db`). Default false. */
  indexWriteThrough?: boolean;
  /** Idle maintenance in the resident process. Default: the binary's default (on). */
  autoMaintenance?: boolean;
  /** Idle time before maintenance may run (`--maintenance-idle`). */
  maintenanceIdleMs?: number;
  /** Loose objects that make idle maintenance due (`--maintenance-loose-threshold`). */
  maintenanceLooseThreshold?: number;
  /** How long the resident process may take to answer its first request. Default 10000. */
  startupTimeoutMs?: number;
}

export interface ClientConfig {
  repoPath: string;
  binaryPath?: string;
  env?: Record<string, string>;
  autoSync?: boolean;
  index?: IndexConfig;
  /** Resident mode (default on); `false` spawns one process per call. */
  resident?: boolean | ResidentConfig;
}

export interface PutResult {
  commit: string;
  tx_hash: string;
  tx_id: string;
}

export interface GetResult {
  doc: unknown;
  tx_hash?: string;
  tx_id?: string;
  op?: string;
}

export interface LogEntry {
  tx_hash: string;
  tx_id: string;
  parent_hash?: string;
  /**
   * When the transaction was written, in nanoseconds since the Unix epoch.
   * A JavaScript number cannot hold every such value, so this one is rounded
   * to the nearest it can hold, a multiple of 256 ns for dates before 2043.
   * That is fine for showing a time (`new Date(timestamp / 1e6)`), not for
   * comparing two transactions: for that use `timestamp_ns`, and identify a
   * transaction by `tx_id` or `tx_hash`.
   */
  timestamp: number;
  /**
   * `timestamp` with every digit the binary printed, for `BigInt()`. Absent
   * only if the binary's output did not have one timestamp per entry.
   */
  timestamp_ns?: string;
  op: string;
}

export interface LogPageOptions {
  /** Maximum entries in the page (`doc log --limit`). Default: the binary's default, 100. */
  limit?: number;
  /** `nextCursor` of the previous page. Omit it for the first page, which starts at the newest transaction. */
  cursor?: string;
}

/** One page of a document's history, newest transaction first. */
export interface LogPage {
  entries: LogEntry[];
  /** Pass it as `cursor` to get the next page; absent on the last page. */
  nextCursor?: string;
}

export interface IndexSyncResult {
  reset: boolean;
  fetched: boolean;
  commits: number;
  txs_applied: number;
  docs_upserted: number;
  docs_deleted: number;
  collections: number;
  last_commit?: string;
}

export interface IndexWatchOptions extends IndexConfig {
  json?: boolean;
  stdio?: "inherit" | "pipe";
}

export interface ObjectStats {
  loose_objects: number;
  loose_bytes: number;
  packs: number;
  pack_bytes: number;
  idx_bytes: number;
}

export interface MaintenanceOptions {
  /** Repack everything into one pack (slower than the default geometric repack). */
  full?: boolean;
  /** Check object connectivity after repacking. */
  fsck?: boolean;
  /** Sidecar to checkpoint and optimize (default: `index.dbPath`, skipped when missing). */
  dbPath?: string;
  /** Leave the SQLite sidecar alone. */
  skipIndex?: boolean;
  /** How long to wait for in-flight writers (default 2 minutes). */
  lockTimeoutMs?: number;
}

export interface MaintenanceResult {
  status: string;
  repo: string;
  strategy: string;
  started_at: string;
  finished_at: string;
  duration_ms: number;
  before: ObjectStats;
  after: ObjectStats;
  steps: { name: string; status: string; detail?: string; duration_ms: number }[];
  fsck?: { ok: boolean; output?: string };
  sqlite?: {
    path: string;
    skipped: boolean;
    reason?: string;
    busy: number;
    log_frames: number;
    checkpointed_frames: number;
    optimized: boolean;
  };
}

export type DoctorStatus = "ok" | "warn" | "critical";

export interface DoctorCheck {
  name: string;
  status: DoctorStatus;
  message: string;
}

export interface DoctorReport {
  status: DoctorStatus;
  repo: string;
  checked_at: string;
  checks: DoctorCheck[];
  main: { exists: boolean; hash?: string; error?: string };
  manifest: {
    present: boolean;
    layout?: string;
    history_mode?: string;
    error?: string;
    detected: { found: boolean; layout?: string; history_mode?: string; error?: string };
    consistent?: boolean;
  };
  objects: ObjectStats;
  stale_locks: { path: string; age_seconds: number }[];
  gc_auto: { set: boolean; value?: string; error?: string };
  remote: {
    tracking_ref: string;
    present: boolean;
    hash?: string;
    ahead: number;
    behind: number;
    local_missing?: boolean;
    error?: string;
  };
  sidecar?: { path: string; exists: boolean; last_commit?: string; behind_commits: number; error?: string };
  maintenance: {
    last_run_at?: string;
    last_status?: string;
    last_strategy?: string;
    last_error?: string;
    last_success_at?: string;
    error?: string;
  };
}

/** Output of one CLI invocation. */
export interface CommandResult {
  exitCode: number;
  stdout: string;
  stderr: string;
}

/** A "timestamp" member of the binary's JSON, with its digits as printed. */
const TIMESTAMP_DIGITS = /"timestamp"\s*:\s*(-?\d+)/g;

function parseJsonOutput<T>(result: CommandResult): T {
  try {
    return JSON.parse(result.stdout) as T;
  } catch (err) {
    const details = result.stderr.trim();
    throw new Error(`ledgerdb json parse failed: ${String(err)}${details ? `: ${details}` : ""}`);
  }
}

/**
 * A ledgerdb command failed. The message keeps the historical format
 * ("Command failed: <binary> <args>\n<stderr>: <stderr>"); `kind` is the
 * `kind` of the CLI error JSON (not_found, validation, conflict, internal).
 */
export class LedgerDBCommandError extends Error {
  readonly exitCode: number | null;
  readonly stdout: string;
  readonly stderr: string;
  readonly kind?: string;

  constructor(message: string, details: { exitCode: number | null; stdout: string; stderr: string }) {
    super(message);
    this.exitCode = details.exitCode;
    this.stdout = details.stdout;
    this.stderr = details.stderr;
    this.kind = parseErrorKind(details.stderr);
  }
}

const DEFAULT_RESIDENT_STARTUP_TIMEOUT_MS = 10000;
/**
 * Entries per page when log() follows a cursor (`doc log --limit`). Each
 * page costs a call, so long histories are read in large pages. At about
 * 300 bytes of JSON per entry, a page is about 1.5 MiB, well below the
 * 10 MiB maxBuffer of one process per call.
 */
const LOG_PAGE_LIMIT = 5000;
/** After this many unexpected exits the client stops restarting the server. */
const MAX_RESIDENT_RESTARTS = 3;

interface ResolvedResidentConfig {
  enabled: boolean;
  indexWriteThrough: boolean;
  autoMaintenance?: boolean;
  maintenanceIdleMs?: number;
  maintenanceLooseThreshold?: number;
  startupTimeoutMs: number;
}

export function resolveBinaryPath(): string {
  if (process.env.LEDGERDB_BIN && process.env.LEDGERDB_BIN.trim() !== "") {
    return process.env.LEDGERDB_BIN;
  }
  const binName = process.platform === "win32" ? "ledgerdb.exe" : "ledgerdb";
  return path.resolve(__dirname, "..", "bin", binName);
}

export class LedgerDBClient {
  private readonly repoPath: string;
  private readonly binaryPath: string;
  private readonly env: NodeJS.ProcessEnv;
  private readonly autoSync: boolean;
  private readonly index: Required<IndexConfig>;
  private readonly resident: ResolvedResidentConfig;
  private residentPromise?: Promise<ResidentProcess | undefined>;
  private residentUnsupported = false;
  private residentRestarts = 0;
  private closed = false;

  constructor(cfg: ClientConfig) {
    if (!cfg.repoPath || cfg.repoPath.trim() === "") {
      throw new Error("repoPath is required");
    }
    // The CLI runs in the repository directory and would resolve a relative
    // path against it: resolve paths here, against this process's working
    // directory.
    this.repoPath = path.resolve(cfg.repoPath);
    this.binaryPath = cfg.binaryPath || resolveBinaryPath();
    this.env = { ...process.env, ...(cfg.env || {}) };
    this.autoSync = cfg.autoSync !== false;
    this.index = {
      dbPath: cfg.index?.dbPath ? path.resolve(cfg.index.dbPath) : path.join(this.repoPath, "index.db"),
      mode: cfg.index?.mode || "state",
      intervalMs: cfg.index?.intervalMs ?? 1000,
      jitterMs: cfg.index?.jitterMs ?? 0,
      batchCommits: cfg.index?.batchCommits ?? 200,
      fast: cfg.index?.fast ?? true,
      fetch: cfg.index?.fetch ?? true,
      onlyChanges: cfg.index?.onlyChanges ?? true,
    };
    this.resident = resolveResidentConfig(cfg.resident, this.env);
  }

  get indexDbPath(): string {
    return this.index.dbPath;
  }

  async get(collection: string, docId: string): Promise<GetResult> {
    return this.execJson<GetResult>(["doc", "get", collection, docId], false);
  }

  async put(collection: string, docId: string, payload: unknown): Promise<PutResult> {
    const data = normalizePayload(payload);
    return this.execJson<PutResult>(["doc", "put", collection, docId, "--payload", data], true);
  }

  async patch(collection: string, docId: string, ops: unknown): Promise<PutResult> {
    const data = normalizePayload(ops);
    return this.execJson<PutResult>(["doc", "patch", collection, docId, "--ops", data], true);
  }

  async delete(collection: string, docId: string): Promise<PutResult> {
    return this.execJson<PutResult>(["doc", "delete", collection, docId], true);
  }

  /**
   * Every transaction of the document, newest first. The binary returns the
   * history in pages; this follows `next_cursor` until the history is
   * complete. The first page has the binary's default size, so a history
   * that fits in it costs one call, and binaries older than v0.2.12, which
   * print the whole history and have no `--limit`, keep working. Each later
   * page holds LOG_PAGE_LIMIT entries.
   */
  async log(collection: string, docId: string): Promise<LogEntry[]> {
    let page = await this.logPage(collection, docId);
    const entries = page.entries;
    while (page.nextCursor) {
      const cursor = page.nextCursor;
      page = await this.logPage(collection, docId, { limit: LOG_PAGE_LIMIT, cursor });
      if (page.nextCursor === cursor) {
        // The binary did not move past the cursor: following it would never end.
        throw new Error(`ledgerdb doc log returned the cursor it was given (${cursor})`);
      }
      entries.push(...page.entries);
    }
    return entries;
  }

  /**
   * One page of the document's history, newest first (`doc log --limit
   * --cursor`). Pass `nextCursor` back as `cursor` until a page has none.
   */
  async logPage(collection: string, docId: string, opts?: LogPageOptions): Promise<LogPage> {
    const args = ["doc", "log", collection, docId];
    if (opts?.limit !== undefined && opts.limit > 0) {
      args.push("--limit", String(opts.limit));
    }
    if (opts?.cursor) {
      args.push("--cursor", opts.cursor);
    }
    const output = await this.run([...this.baseArgs(false, true), ...args]);
    const result = parseJsonOutput<{ entries?: LogEntry[]; next_cursor?: string }>(output);
    const page: LogPage = { entries: result.entries || [] };
    if (result.next_cursor) {
      page.nextCursor = result.next_cursor;
    }
    // JSON.parse rounded each nanosecond timestamp to a number: keep the
    // digits too. Every entry has one "timestamp" member and no other member
    // can hold that text, so the n-th match belongs to the n-th entry.
    const digits = Array.from(output.stdout.matchAll(TIMESTAMP_DIGITS), (match) => match[1]);
    if (digits.length === page.entries.length) {
      page.entries.forEach((entry, i) => {
        entry.timestamp_ns = digits[i];
      });
    }
    return page;
  }

  async revert(collection: string, docId: string, opts: { txId?: string; txHash?: string }): Promise<PutResult> {
    const args = ["doc", "revert", collection, docId];
    if (opts.txId) {
      args.push("--tx-id", opts.txId);
    }
    if (opts.txHash) {
      args.push("--tx-hash", opts.txHash);
    }
    return this.execJson<PutResult>(args, true);
  }

  async indexSync(overrides?: IndexConfig): Promise<IndexSyncResult> {
    return this.execJson<IndexSyncResult>(this.buildIndexArgs("sync", overrides), false);
  }

  startIndexWatch(options?: IndexWatchOptions): ChildProcess {
    const args = this.buildIndexArgs("watch", options);
    const fullArgs = [...this.baseArgs(false, options?.json ?? false), ...args];
    return spawn(this.binaryPath, fullArgs, {
      cwd: this.repoPath,
      env: this.env,
      stdio: options?.stdio || "inherit",
    });
  }

  async push(): Promise<void> {
    await this.execPlain(["push"], false);
  }

  /** Runs `ledgerdb maintenance run` (pack refs/objects, safe prune, sidecar checkpoint). */
  async maintain(options?: MaintenanceOptions): Promise<MaintenanceResult> {
    const args = ["maintenance", "run"];
    if (options?.full) {
      args.push("--full");
    }
    if (options?.fsck) {
      args.push("--fsck");
    }
    if (!options?.skipIndex) {
      args.push("--db", path.resolve(options?.dbPath || this.index.dbPath));
    }
    if (options?.lockTimeoutMs && options.lockTimeoutMs > 0) {
      args.push("--lock-timeout", `${options.lockTimeoutMs}ms`);
    }
    return this.execJson<MaintenanceResult>(args, false);
  }

  /**
   * Runs `ledgerdb doctor`. Warn and critical reports (exit codes 1 and 2)
   * resolve with the report; only failures to inspect the repository reject.
   */
  async doctor(options?: { dbPath?: string }): Promise<DoctorReport> {
    const args = [...this.baseArgs(false, true), "doctor"];
    const dbPath = options?.dbPath || (fs.existsSync(this.index.dbPath) ? this.index.dbPath : undefined);
    if (dbPath) {
      args.push("--db", path.resolve(dbPath));
    }
    let stdout: string;
    try {
      stdout = (await this.run(args)).stdout;
    } catch (err) {
      if (err instanceof LedgerDBCommandError && (err.exitCode === 1 || err.exitCode === 2) && err.stdout.trim() !== "") {
        stdout = err.stdout;
      } else {
        throw err;
      }
    }
    return JSON.parse(stdout) as DoctorReport;
  }

  /**
   * Stops the resident process, if any. Later calls still work, one process
   * per call.
   */
  async close(): Promise<void> {
    this.closed = true;
    const pending = this.residentPromise;
    this.residentPromise = undefined;
    const proc = pending ? await pending : undefined;
    if (proc) {
      await proc.close();
    }
  }

  private async execJson<T>(args: string[], writeOperation: boolean): Promise<T> {
    const fullArgs = [...this.baseArgs(writeOperation, true), ...args];
    return parseJsonOutput<T>(await this.run(fullArgs));
  }

  private async execPlain(args: string[], writeOperation: boolean): Promise<string> {
    const fullArgs = [...this.baseArgs(writeOperation, false), ...args];
    const result = await this.run(fullArgs);
    return result.stdout;
  }

  /** Runs one CLI invocation; rejects with LedgerDBCommandError on a non-zero exit. */
  private async run(args: string[]): Promise<CommandResult> {
    const proc = await this.residentProcess();
    if (!proc) {
      return execFileAsync(this.binaryPath, args, {
        cwd: this.repoPath,
        env: this.env,
        maxBuffer: 10 * 1024 * 1024,
      });
    }
    // A request is never retried on another transport: the server may have
    // applied it before failing.
    const result = decodeServeResponse(await proc.request(args));
    if (result.exitCode !== 0) {
      const details = result.stderr.trim();
      const command = [this.binaryPath, ...args].join(" ");
      const message = `Command failed: ${command}\n${result.stderr}${details ? `: ${details}` : ""}`;
      throw new LedgerDBCommandError(message, result);
    }
    return result;
  }

  private residentProcess(): Promise<ResidentProcess | undefined> {
    if (!this.resident.enabled || this.residentUnsupported || this.closed) {
      return Promise.resolve(undefined);
    }
    if (!this.residentPromise) {
      this.residentPromise = this.startResident();
    }
    const current = this.residentPromise;
    return current.then((proc) => {
      if (!proc || proc.alive) {
        return proc;
      }
      // The server exited since the last call: start a new one, a bounded
      // number of times.
      if (this.residentPromise === current) {
        this.residentRestarts++;
        if (this.residentRestarts > MAX_RESIDENT_RESTARTS) {
          this.residentUnsupported = true;
          this.residentPromise = undefined;
          return undefined;
        }
        this.residentPromise = this.startResident();
      }
      return this.residentProcess();
    });
  }

  private async startResident(): Promise<ResidentProcess | undefined> {
    try {
      return await ResidentProcess.start(
        this.binaryPath,
        this.serveArgs(),
        { cwd: this.repoPath, env: this.env },
        this.resident.startupTimeoutMs
      );
    } catch {
      // Older binaries have no `serve` and exit before answering: keep using
      // one process per call.
      this.residentUnsupported = true;
      return undefined;
    }
  }

  private serveArgs(): string[] {
    const args = ["serve", "--stdio", "--repo", this.repoPath];
    if (this.resident.indexWriteThrough) {
      args.push("--index-db", this.index.dbPath);
    }
    if (this.resident.autoMaintenance !== undefined) {
      args.push(`--auto-maintenance=${this.resident.autoMaintenance}`);
    }
    if (this.resident.maintenanceIdleMs !== undefined && this.resident.maintenanceIdleMs > 0) {
      args.push("--maintenance-idle", `${this.resident.maintenanceIdleMs}ms`);
    }
    if (this.resident.maintenanceLooseThreshold !== undefined && this.resident.maintenanceLooseThreshold > 0) {
      args.push("--maintenance-loose-threshold", String(this.resident.maintenanceLooseThreshold));
    }
    return args;
  }

  private baseArgs(writeOperation: boolean, json: boolean): string[] {
    const args = ["--repo", this.repoPath];
    if (json) {
      args.push("--json");
    }
    if (writeOperation && !this.autoSync) {
      args.push("--sync=false");
    }
    return args;
  }

  private buildIndexArgs(subcommand: "sync" | "watch", overrides?: IndexConfig): string[] {
    const cfg = { ...this.index, ...(overrides || {}) };
    const args = ["index", subcommand, "--db", path.resolve(cfg.dbPath), "--mode", cfg.mode];

    if (subcommand === "watch") {
      if (cfg.intervalMs <= 0) {
        throw new Error("index watch interval must be > 0");
      }
      args.push("--interval", `${cfg.intervalMs}ms`);
      if (cfg.jitterMs && cfg.jitterMs > 0) {
        args.push("--jitter", `${cfg.jitterMs}ms`);
      }
      if (cfg.onlyChanges) {
        args.push("--only-changes");
      }
    }

    if (cfg.batchCommits && cfg.batchCommits > 0) {
      args.push("--batch-commits", String(cfg.batchCommits));
    }
    if (cfg.fast) {
      args.push("--fast");
    }
    if (cfg.fetch === false) {
      args.push("--fetch=false");
    }
    return args;
  }
}

function resolveResidentConfig(value: boolean | ResidentConfig | undefined, env: NodeJS.ProcessEnv): ResolvedResidentConfig {
  const fromEnv = (env.LEDGERDB_RESIDENT || "").trim().toLowerCase();
  const envDisabled = fromEnv === "0" || fromEnv === "false" || fromEnv === "off";
  const cfg: ResidentConfig = typeof value === "boolean" ? { enabled: value } : value || {};
  return {
    enabled: cfg.enabled ?? !envDisabled,
    indexWriteThrough: cfg.indexWriteThrough ?? false,
    autoMaintenance: cfg.autoMaintenance,
    maintenanceIdleMs: cfg.maintenanceIdleMs,
    maintenanceLooseThreshold: cfg.maintenanceLooseThreshold,
    startupTimeoutMs: cfg.startupTimeoutMs ?? DEFAULT_RESIDENT_STARTUP_TIMEOUT_MS,
  };
}

function decodeServeResponse(response: ServeResponse): CommandResult {
  return {
    exitCode: response.exit_code,
    stdout: decodeServeStream(response.stdout, response.stdout_encoding),
    stderr: decodeServeStream(response.stderr, response.stderr_encoding),
  };
}

function decodeServeStream(value: string | undefined, encoding: string | undefined): string {
  if (!value) {
    return "";
  }
  return encoding === "base64" ? Buffer.from(value, "base64").toString("utf8") : value;
}

function parseErrorKind(stderr: string): string | undefined {
  try {
    const parsed = JSON.parse(stderr.trim()) as { kind?: unknown };
    return typeof parsed.kind === "string" ? parsed.kind : undefined;
  } catch {
    return undefined;
  }
}

function normalizePayload(payload: unknown): string {
  if (typeof payload === "string") {
    return payload;
  }
  return JSON.stringify(payload ?? null);
}

function execFileAsync(
  file: string,
  args: string[],
  options: { cwd?: string; env?: NodeJS.ProcessEnv; maxBuffer?: number }
): Promise<CommandResult> {
  return new Promise((resolve, reject) => {
    execFile(file, args, options, (error, stdout, stderr) => {
      const out = stdout.toString();
      const errOut = stderr.toString();
      if (error) {
        const details = errOut.trim();
        const message = details ? `${error.message}: ${details}` : error.message;
        const exitCode = typeof error.code === "number" ? error.code : null;
        reject(new LedgerDBCommandError(message, { exitCode, stdout: out, stderr: errOut }));
        return;
      }
      resolve({ exitCode: 0, stdout: out, stderr: errOut });
    });
  });
}

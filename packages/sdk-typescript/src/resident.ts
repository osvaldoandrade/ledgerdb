import { spawn, type ChildProcessWithoutNullStreams } from "node:child_process";

/** One response line of `ledgerdb serve --stdio`. */
export interface ServeResponse {
  id: unknown;
  exit_code: number;
  stdout: string;
  stderr: string;
  stdout_encoding?: string;
  stderr_encoding?: string;
  index_sync?: { ok: boolean; last_commit?: string; error?: string };
}

interface PendingRequest {
  resolve: (response: ServeResponse) => void;
  reject: (err: Error) => void;
  timer?: NodeJS.Timeout;
}

interface Refable {
  ref?: () => void;
  unref?: () => void;
}

/** Keep at most this much of the server stderr (logs) for error messages. */
const STDERR_TAIL_LIMIT = 64 * 1024;

/**
 * A `ledgerdb serve --stdio` child process. Requests are written as JSON
 * lines and matched to responses by id; the server executes them one at a
 * time, in order. While no request is pending the process and its pipes are
 * unref'd, so an idle client never keeps Node alive; when the parent exits,
 * the server sees EOF on stdin and exits too.
 */
export class ResidentProcess {
  private readonly child: ChildProcessWithoutNullStreams;
  private readonly pending = new Map<number, PendingRequest>();
  private nextId = 1;
  private parts: string[] = [];
  private stderrTail = "";
  private exitError?: Error;
  private readonly exitPromise: Promise<void>;

  private constructor(binaryPath: string, args: string[], options: { cwd?: string; env?: NodeJS.ProcessEnv }) {
    // Default stdio is three pipes.
    this.child = spawn(binaryPath, args, {
      cwd: options.cwd,
      env: options.env,
      windowsHide: true,
    });
    this.child.stdout.setEncoding("utf8");
    this.child.stderr.setEncoding("utf8");
    this.child.stdout.on("data", (chunk: string) => this.onData(chunk));
    // Always drain stderr: a full pipe would block the server.
    this.child.stderr.on("data", (chunk: string) => {
      this.stderrTail = (this.stderrTail + chunk).slice(-STDERR_TAIL_LIMIT);
    });
    // Write errors (EPIPE) surface through "exit"/"error" below.
    this.child.stdin.on("error", () => undefined);
    this.exitPromise = new Promise((resolve) => {
      this.child.once("error", (err) => {
        this.fail(new Error(`ledgerdb serve failed: ${err.message}`));
        resolve();
      });
      this.child.once("exit", (code, signal) => {
        const status = signal ? `signal ${signal}` : `code ${code}`;
        const details = this.stderrTail.trim();
        this.fail(new Error(`ledgerdb serve exited (${status})${details ? `: ${details}` : ""}`));
        resolve();
      });
    });
    this.updateRefs();
  }

  /**
   * Spawns the server and checks that it answers a request. Binaries without
   * `serve` exit before answering, which makes this reject.
   */
  static async start(
    binaryPath: string,
    args: string[],
    options: { cwd?: string; env?: NodeJS.ProcessEnv },
    startupTimeoutMs: number
  ): Promise<ResidentProcess> {
    const proc = new ResidentProcess(binaryPath, args, options);
    try {
      const probe = await proc.request(["--version"], undefined, startupTimeoutMs);
      if (probe.exit_code !== 0) {
        throw new Error(`ledgerdb serve probe failed: ${probe.stderr.trim()}`);
      }
      return proc;
    } catch (err) {
      proc.kill();
      throw err;
    }
  }

  get alive(): boolean {
    return this.exitError === undefined;
  }

  request(args: string[], stdin?: string, timeoutMs?: number): Promise<ServeResponse> {
    if (this.exitError) {
      return Promise.reject(this.exitError);
    }
    const id = this.nextId++;
    const line = JSON.stringify(stdin === undefined ? { id, args } : { id, args, stdin }) + "\n";
    return new Promise<ServeResponse>((resolve, reject) => {
      const entry: PendingRequest = { resolve, reject };
      if (timeoutMs !== undefined && timeoutMs > 0) {
        entry.timer = setTimeout(() => {
          // The request may still run: the process is unusable from now on.
          this.fail(new Error(`ledgerdb serve did not answer within ${timeoutMs}ms`));
          this.kill();
        }, timeoutMs);
      }
      this.pending.set(id, entry);
      this.updateRefs();
      this.child.stdin.write(line);
    });
  }

  /** Ends stdin and waits for the server to exit (killing it after timeoutMs). */
  async close(timeoutMs = 5000): Promise<void> {
    if (this.alive) {
      this.child.stdin.end();
    }
    let timer: NodeJS.Timeout | undefined;
    const timeout = new Promise<void>((resolve) => {
      timer = setTimeout(() => {
        this.kill();
        resolve();
      }, timeoutMs);
    });
    await Promise.race([this.exitPromise, timeout]);
    if (timer) {
      clearTimeout(timer);
    }
  }

  kill(): void {
    if (this.child.exitCode === null && this.child.signalCode === null) {
      this.child.kill();
    }
  }

  private onData(chunk: string): void {
    let start = 0;
    let newline = chunk.indexOf("\n", start);
    while (newline !== -1) {
      this.parts.push(chunk.slice(start, newline));
      const line = this.parts.join("");
      this.parts = [];
      this.dispatch(line);
      start = newline + 1;
      newline = chunk.indexOf("\n", start);
    }
    if (start < chunk.length) {
      this.parts.push(chunk.slice(start));
    }
  }

  private dispatch(line: string): void {
    if (line.trim() === "") {
      return;
    }
    let response: ServeResponse;
    try {
      response = JSON.parse(line) as ServeResponse;
    } catch (err) {
      this.fail(new Error(`ledgerdb serve wrote an invalid response line: ${String(err)}`));
      this.kill();
      return;
    }
    const id = typeof response.id === "number" ? response.id : NaN;
    const entry = this.pending.get(id);
    if (!entry) {
      return;
    }
    this.pending.delete(id);
    if (entry.timer) {
      clearTimeout(entry.timer);
    }
    this.updateRefs();
    entry.resolve(response);
  }

  private fail(err: Error): void {
    if (!this.exitError) {
      this.exitError = err;
    }
    for (const [id, entry] of this.pending) {
      this.pending.delete(id);
      if (entry.timer) {
        clearTimeout(entry.timer);
      }
      entry.reject(err);
    }
    this.updateRefs();
  }

  private updateRefs(): void {
    const busy = this.pending.size > 0;
    // Pipes are net.Socket instances at runtime; their typings omit ref/unref.
    const handles = [this.child, this.child.stdin, this.child.stdout, this.child.stderr] as unknown as Refable[];
    for (const handle of handles) {
      const method = busy ? handle.ref : handle.unref;
      if (typeof method === "function") {
        method.call(handle);
      }
    }
  }
}

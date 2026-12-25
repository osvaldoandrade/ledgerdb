"use strict";

// Run with: npm test (in packages/sdk-typescript), which builds the SDK first.
// The tests load the build (dist/) and run it against a stand-in for the
// ledgerdb binary, so they need neither Go nor a repository.
const assert = require("node:assert/strict");
const fs = require("node:fs");
const os = require("node:os");
const path = require("node:path");
const test = require("node:test");

const { LedgerDBClient } = require("../dist/index.js");

const skip = process.platform === "win32" && "the stand-in binary is a shell script";

// fakeLedgerdb is the program of the stand-in binary; it runs in its own
// process, so it must not use anything from this file. It appends every
// command it receives, with its working directory, to the JSON lines file
// $FAKE_LEDGERDB_CALLS. Like the binary, it resolves --repo against its
// working directory and fails when that is not a directory. `doc log` pages
// through a history of $FAKE_LEDGERDB_TXS transactions (--limit, default
// 100, and --cursor); the timestamp of transaction n is n, or with
// $FAKE_LEDGERDB_TS_BASE that many nanoseconds plus n, printed with every
// digit as the binary prints an int64; with $FAKE_LEDGERDB_UNPAGED it prints the whole history
// and rejects both flags, as binaries before v0.2.12 did, and with
// $FAKE_LEDGERDB_IGNORE_CURSOR it always starts at the newest transaction
// (and fails after ten calls). Every other command prints {}.
// `serve --stdio` answers JSON lines.
function fakeLedgerdb() {
  const fs = require("node:fs");
  const path = require("node:path");

  const flag = (args, name) => {
    const at = args.indexOf(name);
    return at === -1 ? undefined : args[at + 1];
  };
  const hash = (n) => n.toString(16).padStart(64, "0");
  const failure = (kind, message) => ({ exit_code: 1, stdout: "", stderr: JSON.stringify({ code: 1, kind, message }) });

  function docLog(args) {
    const total = Number(process.env.FAKE_LEDGERDB_TXS || 0);
    const base = process.env.FAKE_LEDGERDB_TS_BASE;
    const unpaged = Boolean(process.env.FAKE_LEDGERDB_UNPAGED);
    if (unpaged && (args.includes("--limit") || args.includes("--cursor"))) {
      return failure("validation", "unknown flag");
    }
    const limit = unpaged ? Infinity : Number(flag(args, "--limit") || 100);
    let cursor = flag(args, "--cursor");
    if (process.env.FAKE_LEDGERDB_IGNORE_CURSOR) {
      cursor = undefined;
      // Fail rather than serve a client that would follow the cursor forever.
      if (fs.readFileSync(process.env.FAKE_LEDGERDB_CALLS, "utf8").trim().split("\n").length > 10) {
        return failure("internal", "still asked for pages after ten calls");
      }
    }
    // Transaction n has parent n-1; the newest is number total.
    let n = cursor === undefined ? total : JSON.parse(Buffer.from(cursor, "base64url").toString()).after - 1;
    const entries = [];
    for (; n >= 1 && entries.length < limit; n--) {
      // JSON.stringify cannot print a nanosecond timestamp: mark its place.
      const timestamp = base === undefined ? n : `@timestamp:${n}@`;
      entries.push({ tx_hash: hash(n), tx_id: `tx-${n}`, parent_hash: n > 1 ? hash(n - 1) : undefined, timestamp, op: "put" });
    }
    const page = { entries };
    // A full page whose last transaction has a parent ends with a cursor.
    if (entries.length === limit && n >= 1) {
      page.next_cursor = Buffer.from(JSON.stringify({ after: n + 1 })).toString("base64url");
    }
    const stdout = JSON.stringify(page, null, 2).replace(/"@timestamp:(\d+)@"/g, (_, k) => String(BigInt(base) + BigInt(k)));
    return { exit_code: 0, stdout: stdout + "\n", stderr: "" };
  }

  function run(args) {
    fs.appendFileSync(process.env.FAKE_LEDGERDB_CALLS, JSON.stringify({ args, cwd: process.cwd() }) + "\n");
    if (args[0] === "--version") {
      return { exit_code: 0, stdout: "ledgerdb stand-in\n", stderr: "" };
    }
    const repo = path.resolve(flag(args, "--repo") || ".");
    if (!fs.statSync(repo, { throwIfNoEntry: false })?.isDirectory()) {
      return failure("internal", "open git repo: repository does not exist");
    }
    const doc = args.indexOf("doc");
    if (doc !== -1 && args[doc + 1] === "log") {
      return docLog(args);
    }
    return { exit_code: 0, stdout: "{}\n", stderr: "" };
  }

  const args = process.argv.slice(2);
  if (args[0] !== "serve") {
    const result = run(args);
    process.stdout.write(result.stdout);
    process.stderr.write(result.stderr);
    process.exitCode = result.exit_code;
    return;
  }
  fs.appendFileSync(process.env.FAKE_LEDGERDB_CALLS, JSON.stringify({ args, cwd: process.cwd() }) + "\n");
  let buffered = "";
  process.stdin.setEncoding("utf8");
  process.stdin.on("data", (chunk) => {
    buffered += chunk;
    for (let newline = buffered.indexOf("\n"); newline !== -1; newline = buffered.indexOf("\n")) {
      const request = JSON.parse(buffered.slice(0, newline));
      buffered = buffered.slice(newline + 1);
      process.stdout.write(JSON.stringify({ id: request.id, ...run(request.args) }) + "\n");
    }
  });
}

function shellQuote(value) {
  return `'${value.replace(/'/g, `'\\''`)}'`;
}

// fakeBinary writes the stand-in binary into a new temporary directory.
function fakeBinary(t) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "ledgerdb-client-"));
  t.after(() => fs.rmSync(dir, { recursive: true, force: true }));
  const program = path.join(dir, "fake-ledgerdb.cjs");
  fs.writeFileSync(program, `"use strict";\n(${fakeLedgerdb})();\n`);
  const binaryPath = path.join(dir, "ledgerdb");
  fs.writeFileSync(binaryPath, `#!/bin/sh\nexec ${shellQuote(process.execPath)} ${shellQuote(program)} "$@"\n`, { mode: 0o755 });
  const calls = path.join(dir, "calls.jsonl");
  return {
    dir,
    binaryPath,
    env: { FAKE_LEDGERDB_CALLS: calls },
    calls: () => fs.readFileSync(calls, "utf8").trim().split("\n").map((line) => JSON.parse(line)),
  };
}

function flagValue(args, name) {
  const at = args.indexOf(name);
  return at === -1 ? undefined : args[at + 1];
}

// logFlags returns what each `doc log <collection> <doc_id>` call passed
// after the document id.
function logFlags(calls) {
  return calls
    .filter((call) => call.args.includes("log"))
    .map((call) => call.args.slice(call.args.indexOf("log") + 3));
}

function cursorAfter(n) {
  return Buffer.from(JSON.stringify({ after: n })).toString("base64url");
}

for (const resident of [false, true]) {
  test(`a relative repoPath is resolved against the working directory (resident: ${resident})`, { skip }, async (t) => {
    const fake = fakeBinary(t);
    const repo = path.join(fake.dir, "data", "ledgerdb.git");
    fs.mkdirSync(repo, { recursive: true });
    const repoPath = path.relative(process.cwd(), repo);
    assert.ok(!path.isAbsolute(repoPath));

    const client = new LedgerDBClient({ repoPath, binaryPath: fake.binaryPath, env: fake.env, resident });
    try {
      await client.get("tasks", "t1");
      await client.indexSync();
    } finally {
      await client.close();
    }

    assert.equal(client.indexDbPath, path.join(repo, "index.db"));
    const calls = fake.calls();
    assert.ok(calls.some((call) => call.args.includes("get")));
    for (const call of calls) {
      assert.equal(fs.realpathSync(call.cwd), fs.realpathSync(repo));
      if (call.args.includes("--repo")) {
        assert.equal(flagValue(call.args, "--repo"), repo);
      }
      if (call.args.includes("--db")) {
        assert.equal(flagValue(call.args, "--db"), path.join(repo, "index.db"));
      }
    }
  });
}

test("relative dbPath options are resolved against the working directory", { skip }, async (t) => {
  const fake = fakeBinary(t);
  const relative = (name) => path.relative(process.cwd(), path.join(fake.dir, name));
  const client = new LedgerDBClient({
    repoPath: fake.dir,
    binaryPath: fake.binaryPath,
    env: fake.env,
    resident: false,
    index: { dbPath: relative("index.db") },
  });

  await client.indexSync();
  await client.indexSync({ dbPath: relative("other.db") });
  await client.maintain({ dbPath: relative("other.db") });
  await client.doctor({ dbPath: relative("other.db") });

  const dbPaths = fake.calls().map((call) => flagValue(call.args, "--db"));
  assert.deepEqual(dbPaths, [
    path.join(fake.dir, "index.db"),
    path.join(fake.dir, "other.db"),
    path.join(fake.dir, "other.db"),
    path.join(fake.dir, "other.db"),
  ]);
  assert.equal(client.indexDbPath, path.join(fake.dir, "index.db"));
});

for (const resident of [false, true]) {
  test(`log() follows next_cursor to the first transaction (resident: ${resident})`, { skip }, async (t) => {
    const fake = fakeBinary(t);
    const total = 12345;
    const client = new LedgerDBClient({
      repoPath: fake.dir,
      binaryPath: fake.binaryPath,
      env: { ...fake.env, FAKE_LEDGERDB_TXS: String(total) },
      resident,
    });
    let entries;
    try {
      entries = await client.log("tasks", "t1");
    } finally {
      await client.close();
    }

    assert.equal(entries.length, total);
    entries.forEach((entry, i) => assert.equal(entry.tx_id, `tx-${total - i}`));
    // The first call is the one log() always made; the rest resume from
    // the cursor of the page before, in pages of 5000.
    assert.deepEqual(logFlags(fake.calls()), [
      [],
      ["--limit", "5000", "--cursor", cursorAfter(12246)],
      ["--limit", "5000", "--cursor", cursorAfter(7246)],
      ["--limit", "5000", "--cursor", cursorAfter(2246)],
    ]);
  });
}

test("log() makes one call when the history fits in the first page", { skip }, async (t) => {
  const fake = fakeBinary(t);
  const client = new LedgerDBClient({
    repoPath: fake.dir,
    binaryPath: fake.binaryPath,
    env: { ...fake.env, FAKE_LEDGERDB_TXS: "100" },
    resident: false,
  });

  const entries = await client.log("tasks", "t1");

  assert.equal(entries.length, 100);
  assert.deepEqual(logFlags(fake.calls()), [[]]);
});

test("log() reads the whole history from binaries without --limit", { skip }, async (t) => {
  const fake = fakeBinary(t);
  const client = new LedgerDBClient({
    repoPath: fake.dir,
    binaryPath: fake.binaryPath,
    env: { ...fake.env, FAKE_LEDGERDB_TXS: "250", FAKE_LEDGERDB_UNPAGED: "1" },
    resident: false,
  });

  const entries = await client.log("tasks", "t1");

  assert.equal(entries.length, 250);
  assert.deepEqual(logFlags(fake.calls()), [[]]);
});

test("log() rejects when the binary returns the cursor it was given", { skip, timeout: 10000 }, async (t) => {
  const fake = fakeBinary(t);
  const client = new LedgerDBClient({
    repoPath: fake.dir,
    binaryPath: fake.binaryPath,
    env: { ...fake.env, FAKE_LEDGERDB_TXS: "12345", FAKE_LEDGERDB_IGNORE_CURSOR: "1" },
    resident: false,
  });

  await assert.rejects(client.log("tasks", "t1"), /returned the cursor it was given/);
});

for (const resident of [false, true]) {
  test(`log entries keep every digit of their nanosecond timestamp (resident: ${resident})`, { skip }, async (t) => {
    const fake = fakeBinary(t);
    // A multiple of 256 ns, the spacing of the numbers JavaScript can hold
    // at this magnitude: the three timestamps after it round to it.
    const base = 1766620800123456512n;
    const client = new LedgerDBClient({
      repoPath: fake.dir,
      binaryPath: fake.binaryPath,
      env: { ...fake.env, FAKE_LEDGERDB_TXS: "3", FAKE_LEDGERDB_TS_BASE: String(base) },
      resident,
    });
    let entries;
    try {
      entries = await client.log("tasks", "t1");
    } finally {
      await client.close();
    }

    assert.deepEqual(
      entries.map((entry) => entry.timestamp_ns),
      ["1766620800123456515", "1766620800123456514", "1766620800123456513"],
    );
    // The numbers are what JSON.parse made of them: all three are the base.
    assert.deepEqual(entries.map((entry) => entry.timestamp), [Number(base), Number(base), Number(base)]);
    assert.equal(BigInt(entries[0].timestamp_ns) - BigInt(entries[2].timestamp_ns), 2n);
  });
}

test("small timestamps have the same digits in both fields", { skip }, async (t) => {
  const fake = fakeBinary(t);
  const client = new LedgerDBClient({
    repoPath: fake.dir,
    binaryPath: fake.binaryPath,
    env: { ...fake.env, FAKE_LEDGERDB_TXS: "2" },
    resident: false,
  });

  const page = await client.logPage("tasks", "t1");

  assert.deepEqual(page.entries.map((entry) => [entry.timestamp, entry.timestamp_ns]), [[2, "2"], [1, "1"]]);
});

test("logPage() returns one page and the cursor of the next", { skip }, async (t) => {
  const fake = fakeBinary(t);
  const client = new LedgerDBClient({
    repoPath: fake.dir,
    binaryPath: fake.binaryPath,
    env: { ...fake.env, FAKE_LEDGERDB_TXS: "5" },
    resident: false,
  });
  const ids = (page) => page.entries.map((entry) => entry.tx_id);

  const first = await client.logPage("tasks", "t1", { limit: 2 });
  assert.deepEqual(ids(first), ["tx-5", "tx-4"]);
  assert.equal(first.nextCursor, cursorAfter(4));
  const second = await client.logPage("tasks", "t1", { limit: 2, cursor: first.nextCursor });
  assert.deepEqual(ids(second), ["tx-3", "tx-2"]);
  const last = await client.logPage("tasks", "t1", { limit: 2, cursor: second.nextCursor });
  assert.deepEqual(ids(last), ["tx-1"]);
  assert.equal("nextCursor" in last, false);
  const whole = await client.logPage("tasks", "t1");
  assert.deepEqual(ids(whole), ["tx-5", "tx-4", "tx-3", "tx-2", "tx-1"]);

  assert.deepEqual(logFlags(fake.calls()), [
    ["--limit", "2"],
    ["--limit", "2", "--cursor", cursorAfter(4)],
    ["--limit", "2", "--cursor", cursorAfter(2)],
    [],
  ]);
});

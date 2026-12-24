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
// working directory and fails when that is not a directory; otherwise it
// prints {}. `serve --stdio` answers JSON lines.
function fakeLedgerdb() {
  const fs = require("node:fs");
  const path = require("node:path");

  const flag = (args, name) => {
    const at = args.indexOf(name);
    return at === -1 ? undefined : args[at + 1];
  };
  const failure = (kind, message) => ({ exit_code: 1, stdout: "", stderr: JSON.stringify({ code: 1, kind, message }) });

  function run(args) {
    fs.appendFileSync(process.env.FAKE_LEDGERDB_CALLS, JSON.stringify({ args, cwd: process.cwd() }) + "\n");
    if (args[0] === "--version") {
      return { exit_code: 0, stdout: "ledgerdb stand-in\n", stderr: "" };
    }
    const repo = path.resolve(flag(args, "--repo") || ".");
    if (!fs.statSync(repo, { throwIfNoEntry: false })?.isDirectory()) {
      return failure("internal", "open git repo: repository does not exist");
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

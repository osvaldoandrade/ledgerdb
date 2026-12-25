// Tests of scripts/npm-publish.sh, the script npm-publish.yml publishes the
// npm package with. A fake `npm` on PATH plays the registry: it knows which
// versions are published, whether the package has a trusted publisher and
// which token it accepts, and it records every publish.
//
//   node --test scripts/npm-publish.test.js
//
// The script is bash and runs on the Linux runners; these tests need bash too.

"use strict";

const assert = require("node:assert/strict");
const { spawnSync } = require("node:child_process");
const fs = require("node:fs");
const os = require("node:os");
const path = require("node:path");
const test = require("node:test");

const script = path.join(__dirname, "npm-publish.sh");
const goodToken = "npm_good";

// The fake npm. State lives in $FAKE: published (one version per line),
// publishes.log (one line per publish that npm accepted or refused).
const fakeNpm = `#!/usr/bin/env bash
set -euo pipefail
case "$1" in
  view)
    if [[ "$2" == *@*@* ]]; then
      ver="\${2##*@}"
      grep -qx "$ver" "$FAKE/published" 2>/dev/null && echo "$ver" && exit 0
      echo "npm error code E404" >&2
      exit 1
    fi
    echo "\${FAKE_LATEST:-}"
    ;;
  version)
    node -e 'const fs=require("fs");const p=JSON.parse(fs.readFileSync("package.json"));p.version=process.argv[1];fs.writeFileSync("package.json",JSON.stringify(p,null,2))' "$2"
    echo "v$2"
    ;;
  config)
    echo "$FAKE/cache"
    ;;
  publish)
    shift
    ver="$(node -p 'require("./package.json").version')"
    mkdir -p "$FAKE/cache/_logs"
    log="$FAKE/cache/_logs/2026-12-25T00_00_00_000Z-debug-0.log"
    auth=none
    if [ "\${FAKE_TRUSTED:-}" = 1 ]; then
      auth=oidc
      echo "12 verbose oidc Successfully retrieved and set token" >> "$log"
    else
      echo "12 verbose oidc Failed token exchange request with body message: OIDC token exchange error - package not found" >> "$log"
      if [ "\${NODE_AUTH_TOKEN:-}" = "${goodToken}" ]; then
        auth=token
      fi
    fi
    echo "$ver auth=$auth args=$*" >> "$FAKE/publishes.log"
    if [ "$auth" = none ]; then
      echo "npm error code E404" >&2
      exit 1
    fi
    echo "$ver" >> "$FAKE/published"
    echo "+ @osvaldoandrade/ledgerdb@$ver"
    ;;
  *)
    echo "fake npm: unexpected command $*" >&2
    exit 64
    ;;
esac
`;

// run copies the script into a made-up repository and runs it there.
function run(mode, { tag = "v0.3.2", distTag = "latest", env = {}, published = [], state } = {}) {
  const root = state?.root ?? fs.mkdtempSync(path.join(os.tmpdir(), "npm-publish-test-"));
  const fake = path.join(root, "fake");
  if (!state) {
    fs.mkdirSync(path.join(root, "scripts"), { recursive: true });
    fs.mkdirSync(path.join(root, "npm", "ledgerdb"), { recursive: true });
    fs.mkdirSync(path.join(root, "bin"));
    fs.mkdirSync(fake);
    fs.copyFileSync(script, path.join(root, "scripts", "npm-publish.sh"));
    fs.writeFileSync(
      path.join(root, "npm", "ledgerdb", "package.json"),
      JSON.stringify({ name: "@osvaldoandrade/ledgerdb", version: "0.0.0-dev" }),
    );
    fs.writeFileSync(path.join(root, "bin", "npm"), fakeNpm, { mode: 0o755 });
    fs.writeFileSync(path.join(fake, "published"), published.map((v) => v + "\n").join(""));
  }
  const output = path.join(fake, `output-${mode}`);
  const summary = path.join(fake, `summary-${mode}`);
  fs.writeFileSync(output, "");
  fs.writeFileSync(summary, "");
  const result = spawnSync("bash", [path.join(root, "scripts", "npm-publish.sh"), mode], {
    encoding: "utf8",
    env: {
      PATH: `${path.join(root, "bin")}${path.delimiter}${process.env.PATH}`,
      HOME: root,
      FAKE: fake,
      TAG: tag,
      DIST_TAG: distTag,
      REPO: "osvaldoandrade/ledgerdb",
      RETRY: `gh workflow run npm-publish.yml --ref ${tag}`,
      GITHUB_OUTPUT: output,
      GITHUB_STEP_SUMMARY: summary,
      ...env,
    },
  });
  const read = (file) => (fs.existsSync(file) ? fs.readFileSync(file, "utf8") : "");
  return {
    root,
    code: result.status,
    stdout: result.stdout,
    stderr: result.stderr,
    output: read(output),
    summary: read(summary),
    publishes: read(path.join(fake, "publishes.log")).split("\n").filter(Boolean),
    version: JSON.parse(read(path.join(root, "npm", "ledgerdb", "package.json"))).version,
  };
}

test("trusted publishing publishes with provenance and no token", () => {
  const r = run("trusted", { env: { FAKE_TRUSTED: "1" } });
  assert.equal(r.code, 0, r.stderr);
  assert.equal(r.output, "published=true\n");
  assert.deepEqual(r.publishes, ["0.3.2 auth=oidc args=--access public --tag latest --provenance"]);
  assert.equal(r.version, "0.3.2");
  assert.match(r.summary, /through npm trusted publishing, with provenance: https:\/\/www\.npmjs\.com\/package\/@osvaldoandrade\/ledgerdb\/v\/0\.3\.2/);
  assert.doesNotMatch(r.stdout, /::warning::/);
});

test("without a trusted publisher the trusted attempt reports it and lets the workflow go on", () => {
  const r = run("trusted");
  assert.equal(r.code, 0, r.stderr);
  assert.equal(r.output, "published=false\n");
  assert.deepEqual(r.publishes, ["0.3.2 auth=none args=--access public --tag latest --provenance"]);
  // npm's own log of the exchange is what tells a missing publisher from a misconfigured one.
  assert.match(r.stdout, /Failed token exchange request with body message: OIDC token exchange error - package not found/);
  assert.equal(r.summary, "");
});

test("the token fallback publishes after a trusted attempt that failed, and says how to drop the token", () => {
  const first = run("trusted");
  assert.equal(first.output, "published=false\n");
  const r = run("token", { env: { NODE_AUTH_TOKEN: goodToken }, state: first });
  assert.equal(r.code, 0, r.stderr);
  assert.equal(r.output, "published=true\n");
  assert.deepEqual(r.publishes, [
    "0.3.2 auth=none args=--access public --tag latest --provenance",
    "0.3.2 auth=token args=--access public --tag latest --provenance",
  ]);
  assert.match(r.stdout, /::warning::Published @osvaldoandrade\/ledgerdb@0\.3\.2 with the NPM_TOKEN secret/);
  assert.match(r.summary, /npm trust github @osvaldoandrade\/ledgerdb --file npm-publish\.yml --repository osvaldoandrade\/ledgerdb --allow-publish/);
  assert.doesNotMatch(r.stdout + r.summary, new RegExp(goodToken), "the token must never be printed");
});

test("the fallback fails with what to do when the repository has no token", () => {
  const first = run("trusted");
  const r = run("token", { state: first });
  assert.equal(r.code, 1);
  assert.match(r.stdout, /::error::npm trusted publishing did not authenticate this run, and the repository has no NPM_TOKEN secret/);
  assert.match(r.stdout, /retry: gh workflow run npm-publish\.yml --ref v0\.3\.2/);
  assert.equal(r.publishes.length, 1, "no second publish without a token");
  assert.equal(r.output, "");
});

test("a token npm refuses fails the fallback", () => {
  const r = run("token", { env: { NODE_AUTH_TOKEN: "npm_expired" } });
  assert.equal(r.code, 1);
  assert.match(r.stdout, /::error::npm publish with the NPM_TOKEN secret failed/);
  assert.equal(r.output, "");
});

test("a version npm already has is left alone, in both modes and without a token", () => {
  for (const mode of ["trusted", "token"]) {
    const r = run(mode, { published: ["0.3.2"] });
    assert.equal(r.code, 0, r.stderr);
    assert.equal(r.output, "published=true\n");
    assert.deepEqual(r.publishes, []);
    assert.match(r.stdout, /@osvaldoandrade\/ledgerdb@0\.3\.2 is already on npm/);
  }
});

test("a release older than npm's latest goes under the previous dist-tag", () => {
  const r = run("trusted", { tag: "v0.3.1", env: { FAKE_TRUSTED: "1", FAKE_LATEST: "0.3.2" } });
  assert.equal(r.code, 0, r.stderr);
  assert.deepEqual(r.publishes, ["0.3.1 auth=oidc args=--access public --tag previous --provenance"]);
  assert.match(r.summary, /under the `previous` dist-tag/);
});

test("a newer release, and the first one, take latest", () => {
  for (const latest of ["0.3.0", "0.2.21", ""]) {
    const r = run("trusted", { env: { FAKE_TRUSTED: "1", FAKE_LATEST: latest } });
    assert.deepEqual(r.publishes, ["0.3.2 auth=oidc args=--access public --tag latest --provenance"], `latest=${latest}`);
  }
  // 0.10.0 is newer than 0.9.0: versions compare as numbers, not as text.
  const r = run("trusted", { tag: "v0.10.0", env: { FAKE_TRUSTED: "1", FAKE_LATEST: "0.9.0" } });
  assert.deepEqual(r.publishes, ["0.10.0 auth=oidc args=--access public --tag latest --provenance"]);
});

test("a pre-release keeps the next dist-tag whatever latest is", () => {
  const r = run("trusted", { tag: "v0.4.0-rc.1", distTag: "next", env: { FAKE_TRUSTED: "1", FAKE_LATEST: "0.9.0" } });
  assert.equal(r.code, 0, r.stderr);
  assert.deepEqual(r.publishes, ["0.4.0-rc.1 auth=oidc args=--access public --tag next --provenance"]);
});

test("anything but a release tag, a known dist-tag and a known mode is refused before npm runs", () => {
  for (const [mode, opts] of [
    ["trusted", { tag: "v0.3" }],
    ["trusted", { tag: "0.3.2" }],
    ["trusted", { tag: "v0.3.2; rm -rf /" }],
    ["trusted", { distTag: "beta" }],
    ["publish", {}],
  ]) {
    const r = run(mode, { ...opts, env: { FAKE_TRUSTED: "1" } });
    assert.equal(r.code, 2, `${mode} ${JSON.stringify(opts)}: ${r.stdout}${r.stderr}`);
    assert.deepEqual(r.publishes, []);
    assert.equal(r.version, "0.0.0-dev");
  }
});

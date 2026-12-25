"use strict";

// Run with: node --test packages/sdk-typescript/test/version.test.js
//
// The postinstall script downloads the CLI of the SDK's own version, from
// release v<version>. An SDK version that is not a release cannot install,
// so the SDK must carry the version of the newest release in CHANGELOG.md.
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const test = require("node:test");

const packageDir = path.resolve(__dirname, "..");
const changelogPath = path.resolve(packageDir, "..", "..", "CHANGELOG.md");

// newestRelease returns the version in the first release heading of a
// changelog that lists releases newest first ("## v0.3.1 — 2026-12-24"),
// skipping "## Unreleased", or null when there is none. Any other level-2
// heading in its place throws, so a new heading style cannot silently
// select an older release.
function newestRelease(changelog) {
  for (const line of changelog.split(/\r?\n/)) {
    const heading = /^## (.*)$/.exec(line);
    if (!heading || heading[1].trim() === "Unreleased") {
      continue;
    }
    const release = /^v(\d+\.\d+\.\d+(?:-[0-9A-Za-z.-]+)?)(?:\s|$)/.exec(heading[1].trim());
    if (!release) {
      throw new Error(`CHANGELOG.md: "${line}" is not a release heading like "## v1.2.3 — 2026-12-24"`);
    }
    return release[1];
  }
  return null;
}

test("newestRelease reads the first release heading", () => {
  const changelog = [
    "# Changelog",
    "",
    "## Unreleased",
    "",
    "### Added",
    "",
    "## v0.3.1 — 2026-12-24",
    "",
    "### Fixed",
    "",
    "## v0.3.0 — 2026-12-21",
  ].join("\r\n");

  assert.equal(newestRelease(changelog), "0.3.1");
  assert.equal(newestRelease("## v1.0.0-rc.1 — 2027-01-02\n## v0.3.1 — 2026-12-24"), "1.0.0-rc.1");
  assert.equal(newestRelease("# Changelog\n\n## Unreleased\n"), null);
  assert.throws(() => newestRelease("## Unreleased\n## [0.3.2] - 2026-12-30\n## v0.3.1 — 2026-12-24"), /not a release heading/);
});

test("the SDK version is the newest release in CHANGELOG.md", () => {
  const pkg = JSON.parse(fs.readFileSync(path.join(packageDir, "package.json"), "utf8"));
  const lock = JSON.parse(fs.readFileSync(path.join(packageDir, "package-lock.json"), "utf8"));
  const release = newestRelease(fs.readFileSync(changelogPath, "utf8"));
  assert.ok(release, "CHANGELOG.md has no release heading");

  const fix =
    "The SDK downloads the CLI of its own version, so the pull request that cuts a release " +
    "must bump packages/sdk-typescript/package.json and package-lock.json to it: " +
    `run \`npm version ${release} --no-git-tag-version\` in packages/sdk-typescript.`;
  assert.equal(
    pkg.version,
    release,
    `packages/sdk-typescript/package.json has version ${pkg.version}, but the newest release in CHANGELOG.md is v${release}. ${fix}`
  );
  for (const [field, version] of [
    ["version", lock.version],
    ['packages[""].version', lock.packages[""].version],
  ]) {
    assert.equal(
      version,
      release,
      `packages/sdk-typescript/package-lock.json has ${field} ${version}, but the newest release in CHANGELOG.md is v${release}. ${fix}`
    );
  }
});

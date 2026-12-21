"use strict";

// Run with: node --test packages/sdk-typescript/test/postinstall.test.js
const assert = require("node:assert/strict");
const crypto = require("node:crypto");
const { EventEmitter } = require("node:events");
const fs = require("node:fs");
const os = require("node:os");
const path = require("node:path");
const { PassThrough } = require("node:stream");
const test = require("node:test");

const {
  downloadVerified,
  headersForRedirect,
  parseExpectedSha256,
  request,
} = require("../scripts/postinstall.js");

const RELEASE_URL = "https://github.com/o/r/releases/download/v1.2.3/ledgerdb-linux-amd64";
const STORAGE_URL = "https://release-assets.githubusercontent.com/signed/ledgerdb?sig=abc";

// fakeTransport stands in for node:https: it answers from a route table keyed
// by URL and records the headers each request carried.
function fakeTransport(routes) {
  const calls = [];
  return {
    calls,
    request(url, options, onResponse) {
      const href = new URL(url).href;
      calls.push({ url: href, headers: { ...options.headers } });
      const req = new EventEmitter();
      req.end = () => {
        process.nextTick(() => {
          const route = routes[href];
          if (!route) {
            req.emit("error", new Error(`unexpected request to ${href}`));
            return;
          }
          const res = new PassThrough();
          res.statusCode = route.status;
          res.headers = route.headers || {};
          onResponse(res);
          res.end(route.body || "");
        });
      };
      return req;
    },
  };
}

function sha256(text) {
  return crypto.createHash("sha256").update(text).digest("hex");
}

function tempDir(t) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "ledgerdb-postinstall-"));
  t.after(() => fs.rmSync(dir, { recursive: true, force: true }));
  return dir;
}

test("drops credentials when a redirect leaves the origin", async () => {
  const transport = fakeTransport({
    [RELEASE_URL]: { status: 302, headers: { location: STORAGE_URL } },
    [STORAGE_URL]: { status: 200, body: "binary" },
  });

  const res = await request(RELEASE_URL, { Authorization: "token secret", "User-Agent": "ua" }, 5, transport);
  res.resume();

  assert.equal(transport.calls[0].headers.Authorization, "token secret");
  assert.equal(transport.calls[1].url, STORAGE_URL);
  assert.equal(transport.calls[1].headers.Authorization, undefined);
  assert.equal(transport.calls[1].headers["User-Agent"], "ua");
});

test("resolves relative redirects and refuses plain HTTP", async () => {
  const moved = "https://github.com/o/r/releases/download/v1.2.3/moved";
  const ok = fakeTransport({
    [RELEASE_URL]: { status: 301, headers: { location: "moved" } },
    [moved]: { status: 200, body: "ok" },
  });
  (await request(RELEASE_URL, {}, 5, ok)).resume();
  assert.equal(ok.calls[1].url, moved);

  const downgrade = fakeTransport({
    [RELEASE_URL]: { status: 302, headers: { location: "http://evil.example/ledgerdb" } },
  });
  await assert.rejects(request(RELEASE_URL, {}, 5, downgrade), /non-HTTPS/);
});

test("stops following redirects at the limit", async () => {
  const loop = fakeTransport({
    [RELEASE_URL]: { status: 302, headers: { location: RELEASE_URL } },
  });

  await assert.rejects(request(RELEASE_URL, {}, 2, loop), /HTTP 302/);
  assert.equal(loop.calls.length, 3);
});

test("headersForRedirect keeps same-origin headers untouched", () => {
  const headers = { Authorization: "a", Accept: "*/*" };
  const from = new URL(RELEASE_URL);

  assert.equal(headersForRedirect(headers, from, new URL("https://github.com/elsewhere")), headers);
  assert.deepEqual(headersForRedirect(headers, from, new URL(STORAGE_URL)), { Accept: "*/*" });
});

test("downloadVerified installs a binary whose checksum matches", async (t) => {
  const dir = tempDir(t);
  const destination = path.join(dir, "ledgerdb");
  const transport = fakeTransport({
    [RELEASE_URL]: { status: 302, headers: { location: STORAGE_URL } },
    [STORAGE_URL]: { status: 200, body: "real binary" },
  });

  await downloadVerified(RELEASE_URL, destination, sha256("real binary"), transport);

  assert.equal(fs.readFileSync(destination, "utf8"), "real binary");
  assert.deepEqual(fs.readdirSync(dir), ["ledgerdb"]);
});

test("downloadVerified leaves nothing behind on a checksum mismatch", async (t) => {
  const dir = tempDir(t);
  const destination = path.join(dir, "ledgerdb");
  const transport = fakeTransport({
    [RELEASE_URL]: { status: 200, body: "tampered binary" },
  });

  await assert.rejects(downloadVerified(RELEASE_URL, destination, sha256("real binary"), transport), /sha256 mismatch/);
  assert.deepEqual(fs.readdirSync(dir), []);
});

test("parseExpectedSha256 reads sha256sum listings", () => {
  const sums = [
    "AAAA  dist/ledgerdb-darwin-arm64",
    "BBBB *dist/ledgerdb-linux-amd64",
    "CCCC  ledgerdb-windows-amd64.exe",
  ].join("\r\n");

  assert.equal(parseExpectedSha256(sums, "ledgerdb-darwin-arm64"), "aaaa");
  assert.equal(parseExpectedSha256(sums, "ledgerdb-linux-amd64"), "bbbb");
  assert.equal(parseExpectedSha256(sums, "ledgerdb-windows-amd64.exe"), "cccc");
  assert.equal(parseExpectedSha256(sums, "ledgerdb-linux-arm64"), null);
});

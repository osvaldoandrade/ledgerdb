const crypto = require("node:crypto");
const fs = require("node:fs");
const path = require("node:path");
const https = require("node:https");

const MAX_REDIRECTS = 5;

// Headers that carry credentials. They are scoped to the origin they were
// sent to, like browsers and curl do.
const CREDENTIAL_HEADERS = new Set(["authorization", "proxy-authorization", "cookie"]);

const platformMap = {
  darwin: "darwin",
  linux: "linux",
  win32: "windows",
};
const archMap = {
  x64: "amd64",
  arm64: "arm64",
};

// headersForRedirect returns the headers to send to a redirect target. GitHub
// release downloads redirect to object storage on another host, which must
// never receive credentials meant for GitHub. Once dropped, credentials stay
// dropped for the rest of the redirect chain.
function headersForRedirect(headers, fromUrl, toUrl) {
  if (fromUrl.origin === toUrl.origin) {
    return headers;
  }
  const scoped = {};
  for (const [name, value] of Object.entries(headers)) {
    if (!CREDENTIAL_HEADERS.has(name.toLowerCase())) {
      scoped[name] = value;
    }
  }
  return scoped;
}

// resolveRedirect resolves a Location header (which may be relative) and
// refuses to leave HTTPS: the checksum file travels the same way as the
// binary, so a downgrade would let a network attacker replace both.
function resolveRedirect(fromUrl, location) {
  const next = new URL(location, fromUrl);
  if (next.protocol !== "https:") {
    throw new Error(`refusing redirect from ${fromUrl.origin} to non-HTTPS ${next.origin}`);
  }
  return next;
}

function request(url, headers, redirectsLeft, transport = https) {
  const target = new URL(url);
  return new Promise((resolve, reject) => {
    const req = transport.request(target, { headers }, (res) => {
      const code = res.statusCode || 0;
      const location = res.headers.location;
      if (code >= 300 && code < 400 && location && redirectsLeft > 0) {
        res.resume();
        let next;
        try {
          next = resolveRedirect(target, location);
        } catch (err) {
          reject(err);
          return;
        }
        resolve(request(next, headersForRedirect(headers, target, next), redirectsLeft - 1, transport));
        return;
      }
      if (code !== 200) {
        res.resume();
        reject(new Error(`HTTP ${code} for ${target.href}`));
        return;
      }
      resolve(res);
    });
    req.on("error", reject);
    req.end();
  });
}

function requestHeaders() {
  return { "User-Agent": "@osvaldoandrade/ledgerdb-sdk postinstall", Accept: "*/*" };
}

async function downloadText(url) {
  const res = await request(url, requestHeaders(), MAX_REDIRECTS);
  res.setEncoding("utf8");
  let text = "";
  for await (const chunk of res) {
    text += chunk;
  }
  return text;
}

// parseExpectedSha256 finds the asset's line in a `sha256sum` listing (the
// release lists files as dist/<asset>).
function parseExpectedSha256(sumText, assetName) {
  for (const line of sumText.split(/\r?\n/)) {
    const parts = line.trim().split(/\s+/);
    if (parts.length < 2) continue;
    if (parts[1].replace(/^\*?(dist\/)?/, "") === assetName) {
      return parts[0].toLowerCase();
    }
  }
  return null;
}

// downloadVerified streams the binary into a temporary file and only renames
// it into place once its SHA-256 matches, so a failed or tampered download
// never leaves an executable behind.
async function downloadVerified(url, destination, expectedSha256, transport = https) {
  const res = await request(url, requestHeaders(), MAX_REDIRECTS, transport);
  const tmpPath = `${destination}.download`;
  const hash = crypto.createHash("sha256");
  try {
    await new Promise((resolve, reject) => {
      const file = fs.createWriteStream(tmpPath, { mode: 0o755 });
      res.on("data", (chunk) => hash.update(chunk));
      res.on("error", reject);
      file.on("error", reject);
      file.on("finish", resolve);
      res.pipe(file);
    });
    const got = hash.digest("hex");
    if (got !== expectedSha256) {
      throw new Error(`sha256 mismatch for ${path.basename(url)}: expected ${expectedSha256}, got ${got}`);
    }
    fs.renameSync(tmpPath, destination);
  } finally {
    fs.rmSync(tmpPath, { force: true });
  }
}

async function main() {
  const skip = (process.env.LEDGERDB_SKIP_DOWNLOAD || "").toLowerCase();
  if (skip === "1" || skip === "true") {
    console.log("ledgerdb: skipping download (LEDGERDB_SKIP_DOWNLOAD)");
    return;
  }
  if (process.env.LEDGERDB_BIN && process.env.LEDGERDB_BIN.trim() !== "") {
    console.log("ledgerdb: using LEDGERDB_BIN, skipping download");
    return;
  }

  const platform = platformMap[process.platform];
  const arch = archMap[process.arch];
  if (!platform || !arch) {
    console.warn(`ledgerdb: unsupported platform/arch ${process.platform}/${process.arch}`);
    return;
  }

  const pkg = require("../package.json");
  const tag = process.env.LEDGERDB_RELEASE_TAG || `v${pkg.version}`;
  const base = process.env.LEDGERDB_DOWNLOAD_BASE || `https://github.com/osvaldoandrade/ledgerdb/releases/download/${tag}`;
  const ext = platform === "windows" ? ".exe" : "";
  const assetName = `ledgerdb-${platform}-${arch}${ext}`;
  const url = `${base}/${assetName}`;

  const binDir = path.resolve(__dirname, "..", "bin");
  const binPath = path.join(binDir, platform === "windows" ? "ledgerdb.exe" : "ledgerdb");
  fs.mkdirSync(binDir, { recursive: true });

  console.log(`ledgerdb: downloading ${url}`);
  // Every release publishes SHA256SUMS.txt next to the binaries.
  const expected = parseExpectedSha256(await downloadText(`${base}/SHA256SUMS.txt`), assetName);
  if (!expected) {
    throw new Error(`checksum entry not found for ${assetName} in SHA256SUMS.txt`);
  }
  await downloadVerified(url, binPath, expected);
  if (platform !== "windows") {
    fs.chmodSync(binPath, 0o755);
  }
  console.log(`ledgerdb: installed ${binPath}`);
}

// Tests require this file for its helpers; only npm runs the download.
if (require.main === module) {
  main().catch((err) => {
    console.error("ledgerdb: download failed", err.message || err);
    console.error("ledgerdb: set LEDGERDB_BIN to an existing binary or set LEDGERDB_SKIP_DOWNLOAD=1");
    process.exit(1);
  });
}

module.exports = { downloadVerified, headersForRedirect, parseExpectedSha256, request, resolveRedirect };

#!/usr/bin/env bash
# Builds a LedgerDB release into dist/: the CLI for every supported platform,
# SHA256SUMS.txt, and a CycloneDX SBOM for each binary. release.yml runs it to
# release a tag. The `release build` CI job runs it on every pull request with
# a made-up version, so a change that breaks the release build fails there,
# not when a tag is pushed.
#
#   scripts/release-build.sh <version>
#
# <version> is the release tag, vMAJOR.MINOR.PATCH or
# vMAJOR.MINOR.PATCH-PRERELEASE. It is stamped into every binary (`ledgerdb
# version`) and into the SBOMs.
#
# dist/ is emptied first, then receives:
#   ledgerdb-<os>-<arch>[.exe]      linux, darwin and windows, amd64 and arm64
#   SHA256SUMS.txt                  the SHA-256 of the binaries, named
#                                   dist/ledgerdb-*, as in every release so far
#   ledgerdb-<os>-<arch>.cdx.json   the CycloneDX 1.6 SBOM of that binary
#
# Each SBOM comes from the build information of its binary, so it lists the Go
# version and the modules linked into that binary. The module sets differ
# between platforms. Each module's license is detected from its source and
# recorded as evidence. The main module's source is fetched from the Go module
# proxy at <version>. Before that tag is published, its license is left out
# with a warning.
#
# Requires go (the toolchain line of go.mod builds the binaries), git, python3,
# and sha256sum or shasum.
set -euo pipefail

usage() {
  sed -n '2,/^set -euo/p' "$0" | sed '$d; s/^# \{0,1\}//'
}

die() {
  echo "release-build: $*" >&2
  exit 1
}

case "${1:-}" in
  -h | --help) usage; exit 0 ;;
esac
[ $# -eq 1 ] || { usage >&2; exit 2; }
version="$1"
# The version reaches ldflags and file contents: accept only release versions.
[[ "$version" =~ ^v[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?$ ]] ||
  die "$version is not a release version (vMAJOR.MINOR.PATCH[-PRERELEASE])"

cd "$(dirname "$0")/.."
export LC_ALL=C # sorted globs, so SHA256SUMS.txt lists the files in a stable order
rm -rf dist
mkdir dist
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT

platforms=(linux/amd64 linux/arm64 darwin/amd64 darwin/arm64 windows/amd64 windows/arm64)

# Binaries. `ledgerdb version` reads the version, commit and build date from
# internal/buildinfo.
buildinfo=github.com/osvaldoandrade/ledgerdb/internal/buildinfo
commit="$(git rev-parse HEAD)"
build_date="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
ldflags="-s -w -X ${buildinfo}.Version=${version} -X ${buildinfo}.Commit=${commit} -X ${buildinfo}.Date=${build_date}"
for platform in "${platforms[@]}"; do
  os="${platform%/*}"
  arch="${platform#*/}"
  ext=""
  if [ "$os" = windows ]; then ext=".exe"; fi
  echo "release-build: building ledgerdb for $os/$arch"
  CGO_ENABLED=0 GOOS="$os" GOARCH="$arch" \
    go build -trimpath -ldflags "$ldflags" -o "dist/ledgerdb-$os-$arch$ext" ./cmd/ledgerdb
done

host_ext=""
if [ "$(go env GOHOSTOS)" = windows ]; then host_ext=".exe"; fi
native="dist/ledgerdb-$(go env GOHOSTOS)-$(go env GOHOSTARCH)$host_ext"
got="$("$native" version --json | python3 -c 'import json, sys; print(json.load(sys.stdin)["version"])')"
[ "$got" = "$version" ] || die "$native reports version $got, expected $version"

# Checksums of the binaries only, in the format releases have always had.
if command -v sha256sum >/dev/null 2>&1; then
  sha256sum dist/ledgerdb-* >"$tmp/SHA256SUMS.txt"
else
  shasum -a 256 dist/ledgerdb-* >"$tmp/SHA256SUMS.txt"
fi
mv "$tmp/SHA256SUMS.txt" dist/SHA256SUMS.txt

# SBOMs. tools/release pins cyclonedx-gomod with a tool directive of its go.mod.
# It takes the goos and goarch of the package URLs from the environment, not
# from the binary, so GOOS and GOARCH are set to each binary's platform. It is
# therefore built first, for this machine, into $tmp: `go build tool` builds
# every tool the directives list, so the import path is written once, in go.mod.
# `go tool cyclonedx-gomod` would build it for the GOOS and GOARCH of each call.
(cd tools/release && go build -o "$tmp/" tool)
for platform in "${platforms[@]}"; do
  os="${platform%/*}"
  arch="${platform#*/}"
  ext=""
  if [ "$os" = windows ]; then ext=".exe"; fi
  echo "release-build: writing the SBOM of ledgerdb-$os-$arch$ext"
  GOOS="$os" GOARCH="$arch" "$tmp/cyclonedx-gomod" bin -json -std -licenses \
    -output-version 1.6 -version "$version" \
    -output "dist/ledgerdb-$os-$arch.cdx.json" "dist/ledgerdb-$os-$arch$ext"
  go version -m "dist/ledgerdb-$os-$arch$ext" >"$tmp/buildinfo-$os-$arch.txt"
done

# Check every SBOM against the binary it describes.
python3 - "$version" "$tmp" "${platforms[@]}" <<'PY'
import json
import sys

version, tmp, platforms = sys.argv[1], sys.argv[2], sys.argv[3:]
failures = []
for platform in platforms:
    os_, arch = platform.split("/")
    name = f"ledgerdb-{os_}-{arch}.cdx.json"
    with open(f"dist/{name}") as f:
        bom = json.load(f)
    with open(f"{tmp}/buildinfo-{os_}-{arch}.txt") as f:
        lines = f.read().splitlines()
    go_version = lines[0].rsplit(" ", 1)[1]
    deps = [line.split("\t")[2] for line in lines if line.startswith("\tdep\t")]

    def check(ok, what):
        if not ok:
            failures.append(f"{name}: {what}")

    qualifiers = f"goarch={arch}&goos={os_}"
    main = bom.get("metadata", {}).get("component", {})
    components = bom.get("components", [])
    check(bom.get("bomFormat") == "CycloneDX", "bomFormat is not CycloneDX")
    check(bom.get("specVersion") == "1.6", f"specVersion is {bom.get('specVersion')}, not 1.6")
    check(main.get("version") == version, f"main component version {main.get('version')}, not {version}")
    check(qualifiers in main.get("purl", ""), f"main component purl {main.get('purl')} lacks {qualifiers}")
    names = sorted(c.get("name") for c in components if c.get("name") != "std")
    check(names == sorted(deps), "components differ from the modules in the binary's build information")
    std = [c for c in components if c.get("name") == "std"]
    check(len(std) == 1 and std[0].get("version") == go_version,
          f"no std component at {go_version}, the Go version of the binary")
    wrong = [c["purl"] for c in components if c.get("purl", "").startswith("pkg:golang/") and qualifiers not in c["purl"]]
    check(not wrong, f"{len(wrong)} package URLs lack {qualifiers}, for example {wrong[:1]}")
    licensed = sum(1 for c in components if (c.get("evidence") or {}).get("licenses") or c.get("licenses"))
    print(f"release-build: {name}: {len(components)} components ({len(deps)} modules and Go {go_version}), "
          f"{licensed} with a detected license")

if failures:
    for failure in failures:
        print(f"release-build: {failure}", file=sys.stderr)
    sys.exit(1)
PY

echo "release-build: $version is in dist/:"
ls -l dist

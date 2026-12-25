#!/usr/bin/env bash
# Publishes the npm package (npm/ledgerdb) of one release, with provenance.
# npm-publish.yml runs it once or twice:
#
#   scripts/npm-publish.sh trusted
#       npm trusted publishing: npm exchanges the job's OIDC identity for a
#       short-lived token, so no secret is involved. It only works once the
#       package has a trusted publisher on npmjs.com. When the publish fails,
#       the script prints what npm's log says about the exchange, reports
#       published=false and exits 0, so that the workflow can go on to the
#       fallback.
#
#   scripts/npm-publish.sh token
#       The fallback: a granular npm token in NODE_AUTH_TOKEN, which the
#       workflow takes from the repository secret NPM_TOKEN. It fails when
#       there is no token or when npm refuses the publish.
#
# A version npm already has is left alone, so a re-run is always safe. A final
# release older than the one npm calls `latest` is published under the
# `previous` dist-tag: a release published late must not become the default
# install.
#
# Environment:
#   TAG         the release tag, vMAJOR.MINOR.PATCH or with a -PRERELEASE
#   DIST_TAG    the dist-tag asked for: latest, or next for a pre-release
#   REPO        owner/name of the repository, for the messages
#   RETRY       the command that runs the workflow again, for the messages
#   GITHUB_OUTPUT, GITHUB_STEP_SUMMARY   as GitHub Actions sets them (optional)
#
# Requires node and npm 11.5.1 or later (trusted publishing).
set -euo pipefail

mode="${1:-}"
case "$mode" in
  trusted | token) ;;
  *)
    echo "usage: $0 trusted|token" >&2
    exit 2
    ;;
esac

: "${TAG:?TAG is not set}" "${DIST_TAG:?DIST_TAG is not set}" "${REPO:?REPO is not set}"
retry="${RETRY:-gh workflow run npm-publish.yml --ref $TAG}"

# The tag reaches npm's command line: accept only semantic versions.
if ! [[ "$TAG" =~ ^v[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?$ ]]; then
  echo "::error::tag $TAG is not a release version (vMAJOR.MINOR.PATCH[-PRERELEASE])"
  exit 2
fi
case "$DIST_TAG" in
  latest | next) ;;
  *)
    echo "::error::dist-tag $DIST_TAG is neither latest nor next"
    exit 2
    ;;
esac
ver="${TAG#v}"

output() {
  if [ -n "${GITHUB_OUTPUT:-}" ]; then
    echo "$1" >> "$GITHUB_OUTPUT"
  fi
}

summary() {
  if [ -n "${GITHUB_STEP_SUMMARY:-}" ]; then
    echo "$1" >> "$GITHUB_STEP_SUMMARY"
  fi
}

cd "$(dirname "$0")/../npm/ledgerdb"
name="$(node -p 'require("./package.json").name')"
page="https://www.npmjs.com/package/$name/v/$ver"
trust_command="npm trust github $name --file npm-publish.yml --repository $REPO --allow-publish"

# npm never takes the same version twice: if an earlier attempt got through,
# there is nothing left to do.
if [ "$(npm view "$name@$ver" version 2> /dev/null || true)" = "$ver" ]; then
  echo "$name@$ver is already on npm"
  output published=true
  exit 0
fi

if [ "$mode" = token ] && [ -z "${NODE_AUTH_TOKEN:-}" ]; then
  echo "::error::npm trusted publishing did not authenticate this run, and the repository has no NPM_TOKEN secret to fall back on. A maintainer of the package with 2FA sets up the trusted publisher ($trust_command), or stores a granular npm token that can publish $name as the NPM_TOKEN secret. Then retry: $retry"
  exit 1
fi

dist_tag="$DIST_TAG"
if [ "$dist_tag" = latest ]; then
  latest="$(npm view "$name" dist-tags.latest 2> /dev/null || true)"
  if [[ "$latest" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]] && [ "$latest" != "$ver" ] &&
    [ "$(printf '%s\n%s\n' "$latest" "$ver" | sort -V | tail -n 1)" = "$latest" ]; then
    echo "npm's latest is $latest, newer than $ver: publishing under the previous dist-tag"
    dist_tag=previous
  fi
fi

npm version "$ver" --no-git-tag-version --allow-same-version > /dev/null

# What npm's debug logs say about the OIDC exchange of this job: npm prints
# the registry's answer there only, at a level the console does not show.
oidc_log() {
  local logs
  logs="$(npm config get cache 2> /dev/null || true)/_logs"
  grep -h ' oidc ' "$logs"/*-debug-*.log 2> /dev/null |
    sed -E 's/^[0-9]+ [a-z]+ oidc //' | awk '!seen[$0]++' | tail -n 5 || true
}

if npm publish --access public --tag "$dist_tag" --provenance; then
  output published=true
  if [ "$mode" = trusted ]; then
    echo "Published $name@$ver through npm trusted publishing."
    summary "Published $name@$ver under the \`$dist_tag\` dist-tag through npm trusted publishing, with provenance: $page"
    exit 0
  fi
  echo "::warning::Published $name@$ver with the NPM_TOKEN secret: npm trusted publishing did not authenticate this run. npm is ending direct publishing with tokens that bypass 2FA (https://gh.io/npm-gat-bypass2fa-deprecation); the job summary says how to move to trusted publishing."
  summary "Published $name@$ver under the \`$dist_tag\` dist-tag with the \`NPM_TOKEN\` secret, with provenance: $page"
  summary ""
  summary "npm trusted publishing did not authenticate this run, so the workflow fell back to the token. npm is [ending direct publishing with tokens that bypass 2FA](https://gh.io/npm-gat-bypass2fa-deprecation). To publish without a token, a maintainer of the package runs this once, with npm 11.15 or later and 2FA:"
  summary ""
  summary "    $trust_command"
  summary ""
  summary "A new trusted publisher expires unless it publishes within 2 days, so set it up right before a release. Once a run publishes through trusted publishing, delete the \`NPM_TOKEN\` secret."
  exit 0
fi

if [ "$mode" = trusted ]; then
  echo "npm trusted publishing did not publish $name@$ver. npm's log of the OIDC exchange:"
  reason="$(oidc_log)"
  if [ -n "$reason" ]; then
    while IFS= read -r line; do
      echo "    $line"
    done <<< "$reason"
  else
    echo "    (nothing: npm did not try the exchange, or the publish failed for another reason)"
  fi
  output published=false
  exit 0
fi

echo "::error::npm publish with the NPM_TOKEN secret failed. E404 on the PUT means the token expired, was revoked or cannot write to $name; EOTP means it lacks \"Bypass 2FA\". Replace the secret or set up trusted publishing ($trust_command), then retry: $retry"
exit 1

#!/usr/bin/env bash
# Performance gate: runs the benchmarks listed in bench/gate.conf on two
# revisions of LedgerDB on this machine, in interleaved rounds, and fails when
# the head is significantly slower than the base. tools/benchgate decides,
# with the statistics of benchstat.
#
#   scripts/bench-gate.sh [options] <base-ref> [<head-ref>]
#
# Without <head-ref> the head is the working tree, uncommitted changes
# included, so `scripts/bench-gate.sh origin/main` checks a branch before it
# becomes a pull request.
#
# Options:
#   -n, --rounds N      rounds per side, at least 6 (default: $BENCH_GATE_ROUNDS,
#                       or 8). Below 6, two noisy rounds can move a median.
#   -o, --out DIR       keep the binaries, fixtures and raw results in DIR
#                       (default: a temporary directory, removed on exit)
#   -s, --summary FILE  append the Markdown report to FILE
#   -t, --title TEXT    heading of the Markdown report
#   --base-label TEXT   how the report names the base (default: the ref)
#   --head-label TEXT   how the report names the head (default: the ref)
#   --local-toolchain   build both sides with the local go, not with the
#                       toolchain each side's go.mod names (for offline runs)
#   -h, --help          print this help
#   -- ARGS             pass ARGS to benchgate (for example -- -time 15)
#
# Fairness: both sides run on the same machine, and the side that runs first
# alternates from round to round. The head's black-box benchmarks (bench/*.go)
# measure the base too whenever they compile against it, so a change to a
# benchmark cannot pass for a change in performance. Benchmarks inside other
# packages run each side's own copy.
#
# Allocations: the gate compares the B/op and allocs/op of the benchmarks that
# ask for them (b.ReportAllocs), and of no other. It does not pass -benchmem:
# a benchmark that runs ledgerdb as another process would then report the
# allocations of its own loop, which say nothing about LedgerDB and differ
# whenever the two sides run different benchmark code.
#
# Toolchain: each side is built with the Go toolchain named by the toolchain
# line of its go.mod, the one its release binaries are built with. The go
# command downloads it when needed. A toolchain upgrade is therefore measured
# like any other change.
#
# Exit status: 0 no significant regression, 1 regression, 2 error (a build
# failed, a benchmark failed on the head, or a line of bench/gate.conf ran no
# benchmark on the head).
set -euo pipefail

usage() {
  sed -n '2,/^set -euo/p' "$0" | sed '$d; s/^# \{0,1\}//'
}

die() {
  echo "bench-gate: $*" >&2
  exit 2
}

rounds="${BENCH_GATE_ROUNDS:-8}"
out=""
summary=""
title="Performance gate"
base_label=""
head_label=""
local_toolchain=0
gate_args=()
refs=()
while [ $# -gt 0 ]; do
  case "$1" in
    -n|--rounds) [ $# -ge 2 ] || die "$1 needs a value"; rounds="$2"; shift 2 ;;
    -o|--out) [ $# -ge 2 ] || die "$1 needs a value"; out="$2"; shift 2 ;;
    -s|--summary) [ $# -ge 2 ] || die "$1 needs a value"; summary="$2"; shift 2 ;;
    -t|--title) [ $# -ge 2 ] || die "$1 needs a value"; title="$2"; shift 2 ;;
    --base-label) [ $# -ge 2 ] || die "$1 needs a value"; base_label="$2"; shift 2 ;;
    --head-label) [ $# -ge 2 ] || die "$1 needs a value"; head_label="$2"; shift 2 ;;
    --local-toolchain) local_toolchain=1; shift ;;
    -h|--help) usage; exit 0 ;;
    --) shift; gate_args=("$@"); break ;;
    -*) die "unknown option $1 (see --help)" ;;
    *) refs+=("$1"); shift ;;
  esac
done
if [ ${#refs[@]} -lt 1 ] || [ ${#refs[@]} -gt 2 ]; then
  usage >&2
  exit 2
fi
case "$rounds" in
  ''|*[!0-9]*) die "--rounds must be an integer" ;;
esac
[ "$rounds" -ge 6 ] || die "--rounds must be at least 6: with fewer, two noisy rounds can move a median"
command -v go >/dev/null || die "go is not installed"

root="$(git rev-parse --show-toplevel)"
base_ref="${refs[0]}"
head_ref="${refs[1]:-}"
base_sha="$(git -C "$root" rev-parse --verify --quiet "$base_ref^{commit}")" || die "unknown base revision $base_ref"

if [ -n "$out" ]; then
  mkdir -p "$out"
  work="$(cd "$out" && pwd)"
  keep=1
else
  work="$(mktemp -d "${TMPDIR:-/tmp}/ledgerdb-bench-gate.XXXXXX")"
  keep=0
fi
worktrees=()
cleanup() {
  local wt
  for wt in ${worktrees[@]+"${worktrees[@]}"}; do
    git -C "$root" worktree remove --force "$wt" >/dev/null 2>&1 || true
  done
  git -C "$root" worktree prune >/dev/null 2>&1 || true
  if [ "$keep" = 0 ]; then
    rm -rf "$work"
  fi
}
trap cleanup EXIT

add_worktree() { # <dir> <commit>
  git -C "$root" worktree remove --force "$1" >/dev/null 2>&1 || true
  rm -rf "$1"
  git -C "$root" worktree prune
  git -C "$root" worktree add --quiet --detach "$1" "$2"
  worktrees+=("$1")
}

short() { git -C "$root" rev-parse --short "$1"; }

base_tree="$work/base"
add_worktree "$base_tree" "$base_sha"
base_desc="${base_label:-$base_ref} ($(short "$base_sha"))"
if [ -n "$head_ref" ]; then
  head_sha="$(git -C "$root" rev-parse --verify --quiet "$head_ref^{commit}")" || die "unknown head revision $head_ref"
  head_tree="$work/head"
  add_worktree "$head_tree" "$head_sha"
  head_desc="${head_label:-$head_ref} ($(short "$head_sha"))"
else
  head_tree="$root"
  head_desc="${head_label:-the working tree} ($(short HEAD))"
  if [ -n "$(git -C "$root" status --porcelain)" ]; then
    head_desc="${head_label:-the working tree} ($(short HEAD) with uncommitted changes)"
  fi
fi

# The gate's own configuration and tool come from the head when it has them.
conf="$head_tree/bench/gate.conf"
[ -f "$conf" ] || conf="$root/bench/gate.conf"
[ -f "$conf" ] || die "no bench/gate.conf"

spec_pkg=()
spec_regex=()
spec_time=()
pkgs=()
while read -r pkg regex benchtime extra; do
  case "$pkg" in ''|'#'*) continue ;; esac
  [ -n "$benchtime" ] && [ -z "$extra" ] || die "$conf: want <package> <regex> <benchtime>, got: $pkg $regex $benchtime $extra"
  spec_pkg+=("$pkg")
  spec_regex+=("$regex")
  spec_time+=("$benchtime")
  case " ${pkgs[*]-} " in *" $pkg "*) ;; *) pkgs+=("$pkg") ;; esac
done < "$conf"
[ ${#spec_pkg[@]} -gt 0 ] || die "$conf lists no benchmark"

bin="$work/bin"
rm -rf "$bin" "$work/fixtures"
mkdir -p "$bin/base" "$bin/head" "$work/fixtures/base" "$work/fixtures/head"

test_bin() { # <side> <package>
  local name="${2#./}"
  name="${name//\//_}"
  echo "$bin/$1/${name:-root}.test"
}

# The toolchain line of a tree's go.mod ("local" with --local-toolchain), or
# nothing when it has none: that side then builds with the ambient go.
tree_toolchain() { # <tree>
  if [ "$local_toolchain" = 1 ]; then
    echo local
    return
  fi
  awk '$1 == "toolchain" && $2 ~ /^go[0-9]/ { print $2; exit }' "$1/go.mod"
}
base_toolchain="$(tree_toolchain "$base_tree")"
head_toolchain="$(tree_toolchain "$head_tree")"

side_go() { # <side> <go arguments>: runs go with the side's toolchain
  local side="$1" toolchain
  shift
  if [ "$side" = base ]; then toolchain="$base_toolchain"; else toolchain="$head_toolchain"; fi
  if [ -n "$toolchain" ]; then
    GOTOOLCHAIN="$toolchain" go "$@"
  else
    go "$@"
  fi
}

build_tests() { # <side> <tree>
  local pkg
  for pkg in "${pkgs[@]}"; do
    [ -d "$2/$pkg" ] || continue # the package is new on the head
    (cd "$2" && side_go "$1" test -c -o "$(test_bin "$1" "$pkg")" "$pkg") || return 1
  done
}

# Resolving the version downloads the toolchain when the machine lacks it.
base_go="$(cd "$base_tree" && side_go base env GOVERSION)" || die "cannot get the base's Go toolchain (${base_toolchain:-go})"
head_go="$(cd "$head_tree" && side_go head env GOVERSION)" || die "cannot get the head's Go toolchain (${head_toolchain:-go})"
echo "bench-gate: base $base_desc on $base_go, head $head_desc on $head_go, $rounds rounds per side" >&2
echo "bench-gate: building" >&2
(cd "$root/tools/benchgate" && go build -o "$bin/benchgate" .) || die "cannot build tools/benchgate"
(cd "$head_tree" && side_go head build -o "$bin/head/ledgerdb" ./cmd/ledgerdb) || die "cannot build the head"
build_tests head "$head_tree" || die "cannot build the head's benchmarks"
(cd "$base_tree" && side_go base build -o "$bin/base/ledgerdb" ./cmd/ledgerdb) || die "cannot build the base"

notes=()
if [ -d "$head_tree/bench" ] && [ -d "$base_tree/bench" ]; then
  rm -f "$base_tree"/bench/*.go
  cp "$head_tree"/bench/*.go "$base_tree/bench/"
  if ! (cd "$base_tree" && side_go base test -c -o "$(test_bin base ./bench)" ./bench) >"$work/overlay.log" 2>&1; then
    echo "bench-gate: the head's bench/ does not compile against the base; the base runs its own (see $work/overlay.log)" >&2
    git -C "$base_tree" checkout --quiet -- bench
    git -C "$base_tree" clean -fdq -- bench
    notes+=("The base ran its own bench/ code: the head's does not compile against it.")
  fi
fi
build_tests base "$base_tree" || die "cannot build the base's benchmarks"

for side in base head; do
  : >"$work/$side.txt"
  : >"$work/$side.err"
done

run_side() { # <side> <tree> <round>; returns 1 when a benchmark failed, or a line ran none on the head
  local side="$1" tree="$2" i testbin status=0 run="$work/$side.run"
  for i in "${!spec_pkg[@]}"; do
    testbin="$(test_bin "$side" "${spec_pkg[$i]}")"
    [ -x "$testbin" ] || continue # absent on this side: reported as new or removed
    if ! (cd "$tree/${spec_pkg[$i]}" &&
      LEDGERDB_BENCH_BIN="$bin/$side/ledgerdb" LEDGERDB_BENCH_FIXTURES="$work/fixtures/$side" \
        "$testbin" -test.run '^$' -test.bench "${spec_regex[$i]}" -test.benchtime "${spec_time[$i]}" \
        -test.count 1 -test.timeout 30m) >"$run" 2>>"$work/$side.err"; then
      echo "bench-gate: ${spec_pkg[$i]} ${spec_regex[$i]} failed on the $side in round $3" >&2
      status=1
    elif [ "$side" = head ] && ! grep -q '^Benchmark' "$run"; then
      # gate.conf is the head's: a line of it whose pattern matches no
      # benchmark there (a sub-benchmark renamed, a typing error) would
      # compare nothing, and the test binary exits with success.
      echo "bench-gate: ${spec_pkg[$i]} ${spec_regex[$i]} ran no benchmark on the head in round $3" >&2
      echo "bench-gate: ${spec_pkg[$i]} ${spec_regex[$i]} ran no benchmark: the pattern matches nothing" >>"$work/$side.err"
      status=1
    fi
    cat "$run" >>"$work/$side.txt"
  done
  return $status
}

head_failed=0
base_failed=0
started=$(date +%s)
for round in $(seq 1 "$rounds"); do
  if [ $((round % 2)) -eq 1 ]; then order="base head"; else order="head base"; fi
  for side in $order; do
    if [ "$side" = base ]; then
      run_side base "$base_tree" "$round" || base_failed=1
    else
      run_side head "$head_tree" "$round" || head_failed=1
    fi
  done
  echo "bench-gate: round $round/$rounds done ($(($(date +%s) - started))s)" >&2
done
if [ "$base_failed" = 1 ]; then
  notes+=("Some benchmarks failed on the base; they are reported as new.")
fi

cpu="$(awk '/^cpu: /{sub(/^cpu: /, ""); print; exit}' "$work/head.txt")"
if [ "$base_go" = "$head_go" ]; then
  toolchains="Both sides built with $head_go."
else
  toolchains="The base built with $base_go, the head with $head_go."
fi
context="Base \`$base_desc\`, head \`$head_desc\`: $rounds interleaved rounds per side on one machine${cpu:+ ($cpu)}. $toolchains"
for note in ${notes[@]+"${notes[@]}"}; do
  context="$context $note"
done

set +e
"$bin/benchgate" ${summary:+-summary "$summary"} -title "$title" -context "$context" \
  ${gate_args[@]+"${gate_args[@]}"} "$work/base.txt" "$work/head.txt"
verdict=$?
set -e

if [ "$keep" = 1 ]; then
  echo "bench-gate: raw results in $work/base.txt and $work/head.txt" >&2
fi
if [ "$head_failed" = 1 ]; then
  echo "bench-gate: benchmarks failed on the head:" >&2
  tail -n 40 "$work/head.err" >&2
  if [ -n "$summary" ]; then
    printf '\n**Benchmarks failed on the head**, so the comparison above is incomplete. See the job log.\n\n' >>"$summary"
  fi
  exit 2
fi
exit "$verdict"

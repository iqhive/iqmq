#!/usr/bin/env bash
# Report-only: upgrade every driver module's dependencies in a scratch copy and
# build/test them, to learn about upcoming client incompatibilities early.
#
# Each module that fails is named with the stage it failed at, because they are
# different news: a graph that cannot be upgraded (a dependency that needs a
# newer Go, say), a module that does not build, or tests that fail, which are
# the ones a user who upgrades the client will meet.
#
# The tests that hold a driver's advertised client version to the linked one
# are skipped here and nowhere else. They fail whenever the client moves, which
# is what this script does to it, so every upgraded driver was reported and a
# real incompatibility looked like the rest. The versions that moved are in
# `go get`'s own lines. hack/upcoming-compat_test.sh holds PIN_TESTS to the
# names in the tree.
set -euo pipefail
PIN_TESTS='^(TestClientPinMatchesTheLinkedModule|TestThePageNamesTheLinkedClient)$'
root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
# The host CPU ceiling. This script invokes `go` itself, so it is capped when
# run by hand and not only when a make recipe exports the cap into it.
# hack/cpucap.sh carries the arithmetic; the eval is a
# no-op beyond re-deriving the same GOMAXPROCS and -p when make already set
# them, and it never RAISES either.
eval "$("$root/hack/cpucap.sh" env)"
export GOWORK=off
tmp="$(mktemp -d)"; trap 'rm -rf "$tmp"' EXIT
cp -r "$root/." "$tmp/"
# Read before the loop: a list that fails inside `for ... in $(...)` is an empty
# list, and a run over no module would report that every module passes.
modules="$("$tmp/hack/modules.sh")" || { echo "upcoming-compat: hack/modules.sh failed, so no module was checked" >&2; exit 2; }
failures=()
checked=0
for m in $modules; do
  case "$m" in drivers/*|integrations/*|codec/*) ;; *) continue ;; esac
  [ -f "$tmp/$m/go.mod" ] || continue
  checked=$((checked + 1))
  echo "==> $m"
  cd "$tmp/$m"
  if ! { go get -u ./... && go mod tidy; }; then
    failures+=("$m: its dependencies cannot be upgraded")
  elif ! go build ./...; then
    failures+=("$m: does not build with upgraded dependencies")
  elif ! go test -short -count=1 -skip "$PIN_TESTS" ./...; then
    failures+=("$m: tests fail with upgraded dependencies")
  else
    continue
  fi
  echo "!!! ${failures[-1]}" >&2
done
cd "$root"
if [ "$checked" -eq 0 ]; then
  echo "upcoming-compat: hack/modules.sh lists no driver, integration or codec module, so nothing was checked" >&2
  exit 2
fi
if [ "${#failures[@]}" -eq 0 ]; then
  echo "upcoming-compat: every module upgrades, builds and passes"
  exit 0
fi
{
  echo "upcoming-compat: ${#failures[@]} module(s) not ready for upgraded dependencies:"
  printf -- '- %s\n' "${failures[@]}"
} | tee -a "${GITHUB_STEP_SUMMARY:-/dev/null}" >&2
exit 1

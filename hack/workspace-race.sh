#!/usr/bin/env bash
# Race-test each module of a CI group (hack/module-groups.json) against the rest
# of THIS tree: hack/workspace-race.sh GROUP
#
# ci.yml tests every module with GOWORK=off, so a driver builds the root module
# and its other siblings from the module cache, at the release its go.mod
# names. A change to the core is then never tested against this tree's drivers
# until the next release's train, and only the conformance suites (through
# their replace lines) see the two together. This runs the same race tests in
# workspace mode, where every module builds its siblings from this checkout.
# .github/workflows/workspace-race.yml runs it once a week.
#
# Each module tests only the packages of its own module, so a module nested
# under another is never tested twice, whatever `./...` matches.
set -euo pipefail
root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
if [ "${CPU_POLICY_HELD:-}" != 1 ] && command -v cpu-policy >/dev/null 2>&1; then
  exec cpu-policy run --kind unit -- "$0" "$@"
fi
eval "$("$root/hack/cpucap.sh" env)"
group="${1:?group}"
list="$(python3 -c '
import json, sys
groups = json.load(open(sys.argv[1]))
if sys.argv[2] not in groups:
    sys.exit("workspace-race: %s has no group %r; its groups are %s" % (sys.argv[1], sys.argv[2], ", ".join(groups)))
print("\n".join(groups[sys.argv[2]]))
' "$root/hack/module-groups.json" "$group")" || exit 2
export GOWORK="$root/go.work"
status=0; ran=0
while IFS= read -r m; do
  [ -n "$m" ] && [ -f "$root/$m/go.mod" ] || continue
  path="$(awk '$1 == "module" { print $2; exit }' "$root/$m/go.mod")"
  pkgs="$(cd "$root/$m" && go list -f "{{if eq .Module.Path \"$path\"}}{{.ImportPath}}{{end}}" ./...)"
  [ -n "$pkgs" ] || continue
  echo "==> $m (workspace)"; ran=$((ran+1))
  # shellcheck disable=SC2086 # one package per word
  if ! (cd "$root/$m" && go test -race -count=1 -shuffle=on $pkgs); then echo "!!! $m failed" >&2; status=1; fi
done <<< "$list"
[ "$ran" -gt 0 ] || { echo "workspace-race: group $group tested nothing" >&2; exit 1; }
exit $status

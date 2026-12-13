#!/usr/bin/env bash
# Self-test for hack/upcoming-compat.sh, over a throwaway tree and a stub `go`.
#
# The script's output is a monthly report nobody can act on unless it says what
# kind of failure each module had, and it used to say one sentence for all of
# them, the expected client-pin failures included. The stub fails the stage a
# module is named for, so every kind is watched here without a download.
#
# Usage: hack/upcoming-compat_test.sh
set -uo pipefail
root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$root" || exit 2
pass=0
fail=0
ok() { printf '  ok        %s\n' "$1"; pass=$((pass + 1)); }
bad() { printf '  FAILED    %s\n%s\n' "$1" "$2"; fail=$((fail + 1)); }

dir="$(mktemp -d)"
trap 'rm -rf "$dir"' EXIT
mkdir -p "$dir/tree/hack" "$dir/bin"
cp hack/upcoming-compat.sh hack/modules.sh hack/cpucap.sh "$dir/tree/hack/"
module() { mkdir -p "$dir/tree/$1"; echo "module $1" > "$dir/tree/$1/go.mod"; }

# pins fails every test run that does not skip the pin tests, as a driver whose
# client moved does.
cat > "$dir/bin/go" <<'STUB'
#!/usr/bin/env bash
case "$(basename "$PWD"):$1" in
  noupgrade:get | nobuild:build | tests:test) echo "stub: $1 failed"; exit 1 ;;
  pins:test)
    while [ "$#" -gt 1 ]; do
      [ "$1" = -skip ] && [[ TestClientPinMatchesTheLinkedModule =~ $2 ]] &&
        [[ TestThePageNamesTheLinkedClient =~ $2 ]] && exit 0
      shift
    done
    echo "stub: the pin tests ran"
    exit 1 ;;
esac
exit 0
STUB
chmod +x "$dir/bin/go"
run() { PATH="$dir/bin:$PATH" GITHUB_STEP_SUMMARY="$dir/summary" "$dir/tree/hack/upcoming-compat.sh" 2>&1; }

module drivers/pins
module drivers/fine
if out="$(run)"; then
  ok "a moved client pin alone is not a failure"
else
  bad "a moved client pin alone is not a failure" "$out"
fi

module drivers/noupgrade
module drivers/nobuild
module codec/tests
out="$(run)" && st=0 || st=$?
want="upcoming-compat: 3 module(s) not ready for upgraded dependencies:
- codec/tests: tests fail with upgraded dependencies
- drivers/nobuild: does not build with upgraded dependencies
- drivers/noupgrade: its dependencies cannot be upgraded"
if [ "$st" = 1 ] && [ "$(tail -n 4 <<< "$out")" = "$want" ] && [ "$(cat "$dir/summary")" = "$want" ]; then
  ok "each failure is named with its stage"
else
  bad "each failure is named with its stage" "exit $st
$out"
fi

# A module list that fails or is empty checked nothing, which is not a pass.
for list in 'echo drivers/fine; exit 1' 'echo .'; do
  printf '#!/usr/bin/env bash\n%s\n' "$list" > "$dir/tree/hack/modules.sh"
  out="$(run)" && st=0 || st=$?
  if [ "$st" = 2 ] && grep -q "checked$" <<< "$out"; then
    ok "a module list that is \`$list\` is refused"
  else
    bad "a module list that is \`$list\` is refused" "exit $st
$out"
  fi
done

# The skip is by name, so it has to name exactly the tests that hold a pin: a
# pin test it misses is reported as an incompatibility every month, and a name
# it holds that no test has hides nothing today and could tomorrow.
tree="$(git grep -hoE '^func Test[A-Za-z0-9_]+' -- 'drivers/*clientpin_test.go' | sed 's/^func //' | sort -u)"
skipped="$(sed -n "s/^PIN_TESTS='^(\(.*\))\$'\$/\1/p" hack/upcoming-compat.sh | tr '|' '\n' | sort -u)"
if [ -n "$tree" ] && [ "$tree" = "$skipped" ]; then
  ok "the skipped tests are the tree's client pin tests"
else
  bad "the skipped tests are the tree's client pin tests" "in the tree:
$tree
skipped:
$skipped"
fi

echo "upcoming-compat self-test: $pass passed, $fail failed"
[ "$fail" -eq 0 ]

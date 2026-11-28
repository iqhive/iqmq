#!/usr/bin/env bash
# The release a tag follows, and the notes release.yml publishes for it:
#
#   release/notes.sh previous <tag>   -> "<tag> <commit>" of the release before it, or nothing
#   release/notes.sh notes <tag>      -> the notes, Markdown, one line per commit since that release
#
# <tag> is a root tag (vX.Y.Z) or a module tag (drivers/kafka/vX.Y.Z). The
# release before it is read from release/manifest.yaml's history, not from the
# tags: the newest commit before the tag's at which the module's `version:`
# took the value it held before this release. That commit is where the
# previous release was prepared.
#
# It used to be `git describe --match 'v[0-9]*' <tag>^`, the nearest root tag
# behind the release commit. Main's history was rewritten on 2026-11-25 and
# the v1.1.0 to v1.1.3 tags stayed on the old commits, so describe answered
# v1.0.10 for v1.1.4 and the notes would have listed 153 commits, three
# releases' worth. The manifest's history is on the branch whatever happens to
# the tags, and a patch made on an older line reads that line's history.
set -euo pipefail
root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
manifest="$root/release/manifest.sh"
cd "$root"

mode="${1:?usage: notes.sh previous|notes <tag>}"
tag="${2:?usage: notes.sh previous|notes <tag>}"
case "$tag" in
  v*) module=. prefix= ;;
  */v*) module="${tag%/v*}" prefix="${tag%/v*}/" ;;
  *) echo "notes.sh: unrecognised tag $tag" >&2; exit 2 ;;
esac
rc="$(git rev-parse -q --verify "refs/tags/$tag^{commit}")" || { echo "notes.sh: no tag $tag" >&2; exit 1; }

tmp="$(mktemp)"
trap 'rm -f "$tmp"' EXIT
# version_at <module> <commit>: the module's manifest version at that commit,
# or nothing when the commit has no manifest or no entry for the module.
version_at() {
  git show "$2:release/manifest.yaml" > "$tmp" 2>/dev/null || return 0
  IQMQ_RELEASE_MANIFEST="$tmp" "$manifest" version "$1" 2>/dev/null || true
}

# previous_of <module> <tag prefix>: walk the commits that changed the
# manifest, newest first, from the release commit. Skip those that already
# carry this release's version (the release commit, or an earlier one that
# recorded an independent patch before it was tagged), then follow the run that
# carries the version before it back to its first commit.
previous_of() {
  local current prev="" at="" c v
  current="$(version_at "$1" "$rc")"
  [ -n "$current" ] || { echo "notes.sh: $tag's commit records no version for $1" >&2; exit 1; }
  for c in $(git log --format=%H "$rc" -- release/manifest.yaml); do
    v="$(version_at "$1" "$c")"
    if [ -z "$prev" ]; then
      [ "$v" = "$current" ] && continue
      [ -n "$v" ] || break
      prev="$v"
    elif [ "$v" != "$prev" ]; then
      break
    fi
    at="$c"
  done
  [ -z "$prev" ] || printf '%s%s %s\n' "$2" "$prev" "$at"
}

# previous: the module's own previous release, or, for a module whose first
# tag is in the commit that added it to the manifest, the root module's: its
# notes then cover what the train they joined covers, not the repository's
# whole history.
previous() {
  local found
  found="$(previous_of "$module" "$prefix")"
  if [ -z "$found" ] && [ "$module" != . ]; then
    found="$(previous_of . "")"
  fi
  [ -z "$found" ] || printf '%s\n' "$found"
}

case "$mode" in
  previous) previous ;;
  notes)
    found="$(previous)"
    range="$rc"
    [ -z "$found" ] || range="${found#* }..$rc"
    printf '# Changes in %s\n\n' "$tag"
    git log --no-merges --format='- %s' "$range"
    ;;
  *) echo "notes.sh: unknown mode $mode" >&2; exit 2 ;;
esac

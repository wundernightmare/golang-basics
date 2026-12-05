#!/bin/sh
# Usage: scripts/tidy-check.sh [MODULE…|--workspace]
# Fails if go mod tidy or go work sync would change files, without modifying
# them. This catches indirect requirements and go.sum entries that builds may
# not expose.
set -eu
cd "$(dirname "$0")/.."

modules=""
workspace=0
if [ "$#" -eq 0 ]; then
  modules="$(scripts/touched-modules.sh --all)"
  workspace=1
elif [ "$1" = "--workspace" ]; then
  workspace=1
else
  modules="$*"
fi

rc=0
for m in $modules; do
  echo "── tidy-check $m"
  # -diff prints the change and exits 1 instead of rewriting go.mod / go.sum;
  # GOWORK=off: each module is tidy on its own (its go.mod replaces).
  if ! (cd "$m" && GOWORK=off go mod tidy -diff); then
    echo "tidy-check: $m/go.mod or go.sum is not tidy — run 'just tidy' and commit" >&2
    rc=1
  fi
done

if [ "$workspace" -eq 1 ]; then
  echo "── tidy-check go.work"
  # `go work sync` has no -diff: run it against copies and restore them.
  all="$(scripts/touched-modules.sh --all)"
  tmp="$(mktemp -d)"
  trap 'rm -rf "$tmp"' EXIT
  for m in $all; do
    mkdir -p "$tmp/$m"
    cp "$m/go.mod" "$tmp/$m/go.mod"
    [ -f "$m/go.sum" ] && cp "$m/go.sum" "$tmp/$m/go.sum"
  done
  [ -f go.work.sum ] && cp go.work.sum "$tmp/go.work.sum"
  go work sync
  for f in go.work.sum $(for m in $all; do echo "$m/go.mod"; [ -f "$m/go.sum" ] && echo "$m/go.sum"; done); do
    [ -f "$tmp/$f" ] || continue
    if ! cmp -s "$f" "$tmp/$f"; then
      echo "tidy-check: go work sync changes $f — run 'just tidy' and commit" >&2
      diff -u "$tmp/$f" "$f" || :
      rc=1
    fi
    cp "$tmp/$f" "$f"
  done
fi

[ "$rc" -eq 0 ] && echo "tidy-check OK"
exit "$rc"

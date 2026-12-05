#!/usr/bin/env bash
# Usage: scripts/mutate.sh [MODULE] [OUT.json] [gremlins flags…]
# Defaults to libs/resilient-http-client; policy comes from .gremlins.yaml.
# Gremlins copies modules to a temporary directory where workspace and relative
# replacements fail and build errors look like kills. This wrapper uses absolute
# replacements with GOWORK=off and verifies the copy before testing mutants.
# -count=1 avoids cached timing; -short keeps per-mutant runs fast and exposes
# behavior not pinned by unit tests.
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
module="${1:-libs/resilient-http-client}"
out="${2:-$root/gremlins-$(basename "$module").json}"
dir="$root/$module"

[ -f "$dir/.gremlins.yaml" ] || { echo "mutate: $module has no .gremlins.yaml" >&2; exit 2; }

tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT

cp "$dir/go.mod" "$dir/go.sum" "$tmp/"
# Directory replaces (no version) → absolute paths. Listed first, on its own:
# a go.mod that is not tidy must stop the run here, not yield no replaces.
replaces="$(cd "$dir" && GOWORK=off go list -m -f '{{if .Replace}}{{if not .Replace.Version}}{{.Path}}={{.Replace.Dir}}{{end}}{{end}}' all)"
while IFS='=' read -r path target; do
  [ -n "$path" ] || continue
  go mod edit -replace="$path=$target" "$tmp/go.mod"
done <<<"$replaces"

export GOWORK=off
export GOFLAGS="-count=1 -short -modfile=$tmp/go.mod"

mkdir "$tmp/probe"
cp -R "$dir/." "$tmp/probe/"
if ! (cd "$tmp/probe" && go test ./... >"$tmp/probe.log" 2>&1); then
  cat "$tmp/probe.log" >&2
  echo "mutate: the suite of $module fails in an out-of-tree copy — gremlins would count every mutant as killed" >&2
  exit 2
fi

cd "$dir" && gremlins unleash --output "$out" "${@:3}"

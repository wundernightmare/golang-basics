#!/usr/bin/env bash
# Usage: scripts/allure-collect.sh <results-dir> [junit-dir] [native-dir]
# Combines JUnit and native Allure results. A nonempty native directory replaces
# the same-named JUnit XML to avoid duplicates; an empty one leaves JUnit as the
# only record of a failed suite.
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
results="${1:?usage: allure-collect.sh <results-dir> [junit-dir] [native-dir]}"
junit="${2:-$root/.reports/junit}"
native="${3:-$root/.reports/allure-native}"

rm -rf "$results"
mkdir -p "$results"

replaced=" "
if [ -d "$native" ]; then
  for dir in "$native"/*/; do
    [ -d "$dir" ] || continue
    name="$(basename "$dir")"
    if ! compgen -G "$dir*-result.json" >/dev/null; then
      echo "allure-collect: $name: no native results — keeping its JUnit file, if any"
      continue
    fi
    # Result, container and attachment files are named by UUID: runs do not
    # collide. environment.properties is the same few lines from each.
    cp "$dir"* "$results/"
    replaced="$replaced$name "
    echo "allure-collect: $name: $(find "$dir" -name '*-result.json' | wc -l | tr -d ' ') native results"
  done
fi

count=0
if [ -d "$junit" ]; then
  for file in "$junit"/*.xml; do
    [ -f "$file" ] || continue
    name="$(basename "$file" .xml)"
    case "$replaced" in
      *" $name "*) echo "allure-collect: $name.xml: replaced by the native results" ;;
      *) cp "$file" "$results/"; count=$((count + 1)) ;;
    esac
  done
fi
echo "allure-collect: $count JUnit files → $results"

if [ -z "$(ls -A "$results")" ]; then
  echo "allure-collect: no results in $junit or $native — run just test-junit and/or just e2e first" >&2
  exit 1
fi

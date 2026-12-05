#!/bin/sh
# Requires every directory with _test.go files to check goroutine leaks through
# testx.Main, containers.Main, goleak.VerifyTestMain, or the container package's
# own Main wrapper. POSIX sh.
set -eu

cd "$(dirname "$0")/.."

if command -v git >/dev/null 2>&1 && git rev-parse --git-dir >/dev/null 2>&1; then
  files="$(git ls-files --cached --others --exclude-standard -- '*_test.go')"
else
  files="$(find . -name '*_test.go' -not -path '*/.cache/*' -not -path '*/node_modules/*' | sed 's|^\./||')"
fi

missing=""
for dir in $(printf '%s\n' "$files" | grep -v '/testdata/' | sed 's|/[^/]*$||' | sort -u); do
  # A deleted file is still in the index until the commit.
  [ -d "$dir" ] || continue

  if ! grep -qE 'testx\.Main\(|containers\.Main\(|goleak\.VerifyTestMain\(|os\.Exit\(Main\(m' "$dir"/*_test.go; then
    missing="$missing  $dir
"
  fi
done

if [ -n "$missing" ]; then
  echo "test packages without a goroutine-leak check (TestMain → testx.Main, containers.Main or goleak.VerifyTestMain):"
  printf '%s' "$missing"
  exit 1
fi

echo "leak-check OK"

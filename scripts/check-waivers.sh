#!/bin/sh
# Fails when a non-Markdown file contains an expired "Remove after YYYY-MM-DD"
# waiver. Usage: [TODAY=YYYY-MM-DD] scripts/check-waivers.sh
# Scans tracked and untracked, non-ignored files with POSIX sh and awk.
set -eu

root="$(cd "$(dirname "$0")/.." && pwd)"
today="${TODAY:-$(date -u +%Y-%m-%d)}"
pattern='[Rr]emove after [0-9]{4}-[0-9]{2}-[0-9]{2}'

if command -v git >/dev/null 2>&1 && git -C "$root" rev-parse --git-dir >/dev/null 2>&1; then
  hits="$(git -C "$root" grep --untracked -nIE "$pattern" -- . ':!*.md' ':!scripts/check-waivers.sh' || true)"
else
  hits="$(cd "$root" && grep -rnIE "$pattern" --exclude='*.md' --exclude=check-waivers.sh \
    --exclude-dir=.git --exclude-dir=node_modules --exclude-dir=.cache . || true)"
fi

printf '%s\n' "$hits" | awk -v today="$today" '
  NF == 0 { next }
  {
    line = $0
    while (match(line, /[Rr]emove after [0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]/)) {
      d = substr(line, RSTART + RLENGTH - 10, 10)
      if (d < today) { print "expired waiver (" d " < " today "): " $0; bad++ }
      else ok++
      line = substr(line, RSTART + RLENGTH)
    }
  }
  END {
    if (bad) { printf "check-waivers: %d expired waiver(s) — remove them or re-date with a reason\n", bad > "/dev/stderr"; exit 1 }
    printf "check-waivers: %d dated waiver(s), none expired (today %s)\n", ok + 0, today
  }'

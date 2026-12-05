#!/bin/sh
# Discover modules from go.work:
#   --all           all modules in workspace order
#   --integration   modules requiring libs/testx/containers
#   --services      service names
#   --mutation      modules with .gremlins.yaml
#   FILE…           deduplicated innermost modules containing FILEs
# Paths outside modules print nothing. POSIX sh; works from any directory.
set -eu

root="$(cd "$(dirname "$0")/.." && pwd)"

all() {
  # Both `use ./x` and the `use ( … )` block form.
  awk '
    /^use[ \t]*\(/ { f = 1; next }
    f && /^\)/     { f = 0; next }
    /^use[ \t]+[^( \t]/ { sub(/^use[ \t]+/, ""); print_mod($0); next }
    f              { print_mod($0) }
    function print_mod(s) { sub(/\/\/.*/, "", s); gsub(/[ \t]/, "", s); sub(/^\.\//, "", s); if (s != "" && s != ".") print s }
  ' "$root/go.work"
}

case "${1:-}" in
  --all)
    all
    ;;
  --integration)
    all | while IFS= read -r m; do
      if grep -qE '(^|[[:space:]])github\.com/wundernightmare/golang-basics/libs/testx/containers([[:space:]]|$)' "$root/$m/go.mod"; then
        printf '%s\n' "$m"
      fi
    done
    ;;
  --services)
    all | sed -n 's|^services/||p'
    ;;
  --mutation)
    all | while IFS= read -r m; do
      [ -f "$root/$m/.gremlins.yaml" ] && printf '%s\n' "$m"
    done
    ;;
  --*)
    echo "touched-modules.sh: unknown flag $1" >&2
    exit 2
    ;;
  *)
    mods="$(all | awk '{ print length($0) "\t" $0 }' | sort -rn | cut -f2)"
    for f in "$@"; do
      f="${f#./}"
      for m in $mods; do
        case "$f" in "$m"/*) printf '%s\n' "$m"; break ;; esac
      done
    done | sort -u
    ;;
esac

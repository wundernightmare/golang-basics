#!/bin/sh
# Print all pins from mise.toml and tracked mise.*.toml profiles as KEY=value.
# GitLab writes versions.env; GitHub appends to GITHUB_OUTPUT. Personal
# mise.local.toml is excluded. POSIX sh; missing expected pins fail the run.
set -eu

dir="${1:-$(cd "$(dirname "$0")/.." && pwd)}"

files=""
for f in "$dir"/mise.toml "$dir"/mise.*.toml; do
  case "$f" in */mise.local.toml|*'*'*) continue ;; esac
  [ -f "$f" ] && files="$files $f"
done
[ -n "$files" ] || { echo "mise-pins: no mise*.toml under $dir" >&2; exit 1; }

pin() {
  # shellcheck disable=SC2086 # $files is a list of paths without spaces
  grep -hE "^\"?$1\"?[[:space:]]*=" $files | head -1 \
    | sed -E 's/^[^=]*=[[:space:]]*"([^"]+)".*/\1/'
}

emit() {
  v="$(pin "$2")"
  if [ -z "$v" ]; then
    echo "mise-pins: no pin for '$2' in$files" >&2
    exit 1
  fi
  echo "$1=$v"
}

# core (mise.toml)
emit GO_VERSION           go
emit GOLANGCI_VERSION     golangci-lint
emit JUST_VERSION         just
emit SHELLCHECK_VERSION   shellcheck
emit NODE_VERSION         node
emit PNPM_VERSION         pnpm
emit GOTESTSUM_VERSION    go:gotest.tools/gotestsum
emit OAPICODEGEN_VERSION  go:github.com/oapi-codegen/oapi-codegen/v2/cmd/oapi-codegen
emit GOJSONSCHEMA_VERSION go:github.com/atombender/go-jsonschema
emit OASDIFF_VERSION      go:github.com/oasdiff/oasdiff
emit SCHEMATHESIS_VERSION SCHEMATHESIS_VERSION
# appsec (mise.appsec.toml)
emit SEMGREP_VERSION      semgrep
emit GITLEAKS_VERSION     gitleaks
emit OSV_VERSION          osv-scanner
emit HADOLINT_VERSION     hadolint
emit SYFT_VERSION         syft
emit GRYPE_VERSION        grype
emit COSIGN_VERSION       cosign
emit GOVULNCHECK_VERSION  go:golang.org/x/vuln/cmd/govulncheck
# perf (mise.perf.toml)
emit K6_VERSION           k6
emit BENCHSTAT_VERSION    go:golang.org/x/perf/cmd/benchstat
emit GREMLINS_VERSION     go:github.com/go-gremlins/gremlins/cmd/gremlins
emit GOTESTCOV_VERSION    go:github.com/vladopajic/go-test-coverage/v2
emit COBERTURA_VERSION    go:github.com/boumenot/gocover-cobertura
# report (mise.report.toml) — "temurin-25": CI uses ${JAVA_VERSION#*-} as the
# major version for setup-java / the eclipse-temurin image tag.
emit JAVA_VERSION         java

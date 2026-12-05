#!/usr/bin/env bash
# Usage: scripts/build-service.sh <service> [output-path]
# Builds a trimmed binary with reproducible VERSION, GIT_SHA, and BUILD_TIME
# metadata derived from Git unless overridden.
# KAFKA_PROVIDER=rdkafka (default) uses cgo; franz uses CGO_ENABLED=0 and the
# kafka_franz tag. FIPS=1 uses Go's FIPS module (GOFIPS140_VERSION, default
# v1.0.0) and requires franz for Kafka services. COVER=1 instruments all
# workspace packages into GOCOVERDIR and is not for releases.
set -euo pipefail

svc="${1:?usage: build-service.sh <service> [output]}"
root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
out="${2:-$root/services/$svc/bin/$svc}"
# The build runs from the service dir: anchor a relative output path to the
# caller's working directory first.
case "$out" in /*) ;; *) out="$PWD/$out" ;; esac
[ -d "$root/services/$svc" ] || { echo "build-service.sh: no services/$svc" >&2; exit 2; }

version="${VERSION:-$(git -C "$root" describe --tags --always --dirty 2>/dev/null || echo dev)}"
revision="${GIT_SHA:-$(git -C "$root" rev-parse HEAD 2>/dev/null || true)}"
build_time="${BUILD_TIME:-$(TZ=UTC git -C "$root" log -1 --format=%cd --date=format-local:%Y-%m-%dT%H:%M:%SZ 2>/dev/null || true)}"

pkg="github.com/wundernightmare/golang-basics/libs/httpx"
ldflags="-s -w -X $pkg.Version=$version -X $pkg.Revision=$revision -X $pkg.BuildTime=$build_time"

cover=()
if [ -n "${COVER:-}" ] && [ "${COVER}" != 0 ]; then
  cover=(-cover -covermode=atomic "-coverpkg=github.com/wundernightmare/golang-basics/...")
fi

provider="${KAFKA_PROVIDER:-rdkafka}"
cgo=0 tags=""
if [ -d "$root/services/$svc/internal/kafkaprovider" ]; then
  case "$provider" in
    rdkafka) cgo=1 ;;
    franz) tags=kafka_franz ;;
    *) echo "build-service.sh: KAFKA_PROVIDER is rdkafka or franz, not '$provider'" >&2; exit 2 ;;
  esac
fi

# GOFIPS140 is always set from FIPS, so a stray GOFIPS140 in the environment
# cannot make a build FIPS (or not) behind the knob's back.
fips=off
case "${FIPS:-0}" in
  0) ;;
  1)
    if [ "$cgo" = 1 ]; then
      echo "build-service.sh: FIPS=1 needs KAFKA_PROVIDER=franz for $svc: the rdkafka provider links librdkafka and OpenSSL through cgo, which Go's FIPS module does not cover" >&2
      exit 2
    fi
    fips="${GOFIPS140_VERSION:-v1.0.0}"
    ;;
  *) echo "build-service.sh: FIPS is 1 or 0, not '$FIPS'" >&2; exit 2 ;;
esac

cd "$root/services/$svc"
GOFIPS140=$fips CGO_ENABLED=$cgo go build -trimpath -tags "$tags" ${cover[@]+"${cover[@]}"} -ldflags="$ldflags" -o "$out" .

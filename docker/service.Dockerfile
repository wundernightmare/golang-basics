# check=skip=InvalidDefaultArgInFrom
# ─────────────────────────────────────────────────────────────────────────────
# One image recipe per SERVICE. Build with GO_VERSION from scripts/mise-pins.sh;
# VERSION, GIT_SHA, and BUILD_TIME supply build metadata. KAFKA_PROVIDER selects
# rdkafka (cgo, static musl) or franz (pure Go). FIPS=1 uses Go's FIPS module and
# requires franz. Runtime is non-root distroless/static with no shell, health
# check, exposed port, or secrets; orchestration owns probes and port publishing.
#
# The .dockerignore allowlist limits context to go.work*, libs, and the selected
# service. Other workspace members are removed before building to preserve cache.
#
# Registry variables support pull-through caches. Base images are digest-pinned;
# Renovate updates them. GOLANG_DIGEST must match the mise Go pin and is checked
# at build time. The check directive suppresses the warning for required
# GO_VERSION. No syntax directive avoids pulling a frontend in closed networks.

# Required: the Go toolchain version, always the mise.toml pin (scripts/
# mise-pins.sh → GO_VERSION). No default so an image can never be built on a
# Go the rest of the repo does not use.
ARG GO_VERSION
ARG ALPINE_VERSION=3.24
ARG DOCKER_HUB=docker.io
ARG GCR=gcr.io
# renovate: datasource=docker depName=golang versioning=docker
ARG GOLANG_DIGEST=sha256:0a5f7fe796599ff487605987432e7619ae45beeb2fba4c2ce0b907879932aebf
# renovate: datasource=docker depName=gcr.io/distroless/static-debian13 currentValue=nonroot
ARG DISTROLESS_DIGEST=sha256:18f4cc26c9ffa7f20a359298be7deadac5c607c8e03a02b8119f1a5fc2f82c99

# ── Stage 1 – builder ────────────────────────────────────────────────────────
FROM ${DOCKER_HUB}/library/golang:${GO_VERSION}-alpine${ALPINE_VERSION}@${GOLANG_DIGEST} AS builder

SHELL ["/bin/ash", "-eo", "pipefail", "-c"]

ARG GO_VERSION
ARG SERVICE
# rdkafka (default) | franz — which Kafka client tasks / consumer / ingest link.
ARG KAFKA_PROVIDER=rdkafka
# 1 = build against Go's FIPS 140-3 module, the snapshot GOFIPS140_VERSION
# (one under $(go env GOROOT)/lib/fips140 of the builder). Same knobs and the
# same rule as scripts/build-service.sh: not with the rdkafka provider.
ARG FIPS=0
ARG GOFIPS140_VERSION=v1.0.0
# The Alpine package mirror (a closed network's proxy), for the C toolchain
# the rdkafka build needs.
ARG ALPINE_MIRROR=https://dl-cdn.alpinelinux.org/alpine
# Module proxy / checksum-db settings, forwarded from the environment
# (`--build-arg GOPROXY` with no value; unset = the Go defaults).
# HTTP_PROXY / HTTPS_PROXY / NO_PROXY are predefined build args.
ARG GOPROXY
ARG GOSUMDB
ARG GONOSUMDB
ARG GOFLAGS
ARG VERSION=dev
ARG GIT_SHA=
ARG BUILD_TIME=

# Fail fast on a missing SERVICE (COPY services/ would otherwise copy them
# all) and on a builder image that is not the pinned Go (stale GOLANG_DIGEST).
RUN test -n "${SERVICE}" || { echo "build-arg SERVICE is required (ping, heartbeat, tasks, consumer, ingest)" >&2; exit 1; } \
 && { test "$(go env GOVERSION)" = "go${GO_VERSION}" \
    || { echo "builder is $(go env GOVERSION), GO_VERSION is ${GO_VERSION}: update GOLANG_DIGEST" >&2; exit 1; }; } \
 && case "${KAFKA_PROVIDER}" in rdkafka|franz) ;; *) echo "KAFKA_PROVIDER: rdkafka or franz, not '${KAFKA_PROVIDER}'" >&2; exit 1 ;; esac \
 && case "${FIPS}" in 0|1) ;; *) echo "FIPS: 1 or 0, not '${FIPS}'" >&2; exit 1 ;; esac

# The C toolchain for cgo (librdkafka): gcc and the musl headers.
RUN sed -i "s#https\?://dl-cdn.alpinelinux.org/alpine#${ALPINE_MIRROR}#" /etc/apk/repositories \
 && apk add --no-cache gcc=~15 musl-dev=~1.2

ENV GOTOOLCHAIN=local
WORKDIR /src

COPY go.work go.work.sum ./
COPY libs ./libs
COPY services/${SERVICE} ./services/${SERVICE}

# Drop the go.work members that are not in the context, then build in
# workspace mode. GOMODCACHE / GOCACHE are BuildKit cache mounts: modules and
# compiled packages survive between builds without ending up in a layer.
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    for d in $(go work edit -json | sed -n 's/.*"DiskPath": "\(.*\)".*/\1/p'); do \
      [ -f "$d/go.mod" ] || go work edit -dropuse="$d"; \
    done \
 && cd "services/${SERVICE}" \
 && cgo=0 tags="" extld="" \
 && if [ -d internal/kafkaprovider ]; then \
      if [ "${KAFKA_PROVIDER}" = franz ]; then tags=kafka_franz; \
      else cgo=1 tags=musl,netgo,osusergo extld='-linkmode external -extldflags "-static"'; fi; \
    fi \
 && fips=off \
 && if [ "${FIPS}" = 1 ]; then \
      [ "$cgo" = 0 ] || { echo "FIPS=1 needs KAFKA_PROVIDER=franz for ${SERVICE}: the rdkafka provider links librdkafka and OpenSSL through cgo, which Go's FIPS module does not cover" >&2; exit 1; }; \
      fips="${GOFIPS140_VERSION}"; \
    fi \
 && GOFIPS140="$fips" CGO_ENABLED="$cgo" go build -trimpath -buildvcs=false -tags "$tags" \
      -ldflags="-s -w $extld \
        -X github.com/wundernightmare/golang-basics/libs/httpx.Version=${VERSION} \
        -X github.com/wundernightmare/golang-basics/libs/httpx.Revision=${GIT_SHA} \
        -X github.com/wundernightmare/golang-basics/libs/httpx.BuildTime=${BUILD_TIME}" \
      -o /out/service . \
 && if [ "$cgo" = 1 ]; then ! ldd /out/service >/dev/null 2>&1 || { echo "not a static binary" >&2; ldd /out/service; exit 1; }; fi

# ── Stage 2 – runtime ────────────────────────────────────────────────────────
# distroless/static: ca-certificates, tzdata and /etc/passwd — no shell, no
# package manager, nothing writable outside /tmp.
FROM ${GCR}/distroless/static-debian13:nonroot@${DISTROLESS_DIGEST} AS runtime

ARG SERVICE
ARG KAFKA_PROVIDER=rdkafka
ARG FIPS=0
ARG VERSION=dev
ARG GIT_SHA=
ARG BUILD_TIME=

LABEL org.opencontainers.image.title="${SERVICE}" \
      org.opencontainers.image.description="golang-basics ${SERVICE} service (kafka provider: ${KAFKA_PROVIDER}, fips: ${FIPS})" \
      org.opencontainers.image.version="${VERSION}" \
      org.opencontainers.image.revision="${GIT_SHA}" \
      org.opencontainers.image.created="${BUILD_TIME}" \
      org.opencontainers.image.vendor="wundernightmare" \
      org.opencontainers.image.source="https://github.com/wundernightmare/golang-basics" \
      org.opencontainers.image.licenses="UNLICENSED"

COPY --from=builder --chown=65532:65532 /out/service /app/service

USER 65532:65532
ENTRYPOINT ["/app/service"]

# syntax=docker/dockerfile:1.7
# Standalone multi-stage build:
#   docker build -t pabal .
#   docker build --build-arg GO_BUILD_TAGS=s3 -t pabal:s3 .
# Fast CI prebuilt packaging (no QEMU, native cross-compile):
#   docker build --target prebuilt --build-arg PREBUILT_DIR=dist/s3 -t pabal:s3 .

FROM --platform=$BUILDPLATFORM mirror.gcr.io/library/alpine:3.21 AS certs
RUN apk add --no-cache ca-certificates && mkdir -p /data && chown 65532:65532 /data

FROM --platform=$BUILDPLATFORM mirror.gcr.io/library/golang:1.27.5-alpine@sha256:116c17d8c68fa18fe4d06e6701246279c4640780f2b45d91282fa33b3bc8e3b1 AS build
ARG TARGETOS=linux
ARG TARGETARCH
ARG GO_BUILD_TAGS=""

WORKDIR /src
ENV CGO_ENABLED=0 \
    GOTOOLCHAIN=local \
    GOFLAGS=-mod=readonly

COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod \
    go mod download

COPY . .
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    if [ -n "$GO_BUILD_TAGS" ]; then \
      GOOS=$TARGETOS GOARCH=$TARGETARCH go build -tags "$GO_BUILD_TAGS" -trimpath -buildvcs=false -ldflags='-s -w' -o /out/pabal ./cmd/pabal; \
    else \
      GOOS=$TARGETOS GOARCH=$TARGETARCH go build -trimpath -buildvcs=false -ldflags='-s -w' -o /out/pabal ./cmd/pabal; \
    fi

FROM scratch AS prebuilt
ARG TARGETARCH
ARG PREBUILT_DIR=dist/base
COPY --from=certs /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=certs --chown=65532:65532 /data/ /data/
COPY ${PREBUILT_DIR}/${TARGETARCH}/pabal /usr/local/bin/pabal
WORKDIR /data
ENV PABAL_DATA_DIR=/data \
    PABAL_ADDR=0.0.0.0:8082
VOLUME ["/data"]
EXPOSE 8082
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/pabal"]

FROM scratch AS runtime
COPY --from=certs /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=certs --chown=65532:65532 /data/ /data/
COPY --from=build /out/pabal /usr/local/bin/pabal
WORKDIR /data
ENV PABAL_DATA_DIR=/data \
    PABAL_ADDR=0.0.0.0:8082
VOLUME ["/data"]
EXPOSE 8082
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/pabal"]

# Build context is the repository root:
#   docker build -t pabal .
#   docker build --build-arg GO_BUILD_TAGS=s3 -t pabal:s3 .
#   docker build --build-arg GO_BUILD_TAGS=gcs -t pabal:gcs .
#   docker build --build-arg GO_BUILD_TAGS=azure -t pabal:az .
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
      GOOS=$TARGETOS GOARCH=$TARGETARCH go build -tags "$GO_BUILD_TAGS" -trimpath -ldflags='-s -w' -o /out/pabal ./cmd/pabal; \
    else \
      GOOS=$TARGETOS GOARCH=$TARGETARCH go build -trimpath -ldflags='-s -w' -o /out/pabal ./cmd/pabal; \
    fi && \
    mkdir -p /data

FROM gcr.io/distroless/static-debian12:nonroot@sha256:afa5c872c891853ca7fcf1f12c3edb23f7eeef36189728842dd51042ff57f7ab

COPY --from=build --chown=65532:65532 /data/ /data/
COPY --from=build /out/pabal /usr/local/bin/pabal

WORKDIR /data
ENV PABAL_DATA_DIR=/data \
    PABAL_ADDR=0.0.0.0:8082

VOLUME ["/data"]
EXPOSE 8082

USER 65532:65532
ENTRYPOINT ["/usr/local/bin/pabal"]

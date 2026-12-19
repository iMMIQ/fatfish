# syntax=docker/dockerfile:1

ARG ALPINE_IMAGE=alpine:3.23
ARG GO_IMAGE=golang:1.27-alpine

# ================= Stage 1: Minimal Alpine Runtime Base =================
# Build standalone via `--target runtime-base` for host-mounted binary deployments.
FROM ${ALPINE_IMAGE} AS runtime-base

ARG ALPINE_MIRROR=""

RUN if [ -n "${ALPINE_MIRROR}" ]; then \
      sed -i -E "s|https?://dl-cdn.alpinelinux.org|${ALPINE_MIRROR}|g" /etc/apk/repositories; \
    fi && \
    apk add --no-cache \
      ca-certificates \
      graphviz \
      poppler-utils \
      rsvg-convert \
      tzdata && \
    addgroup -g 65532 -S nonroot && \
    adduser -u 65532 -S -G nonroot -H -D nonroot && \
    mkdir -p /app/data /app/configs /app/assets/fonts && \
    chown -R 65532:65532 /app/data /app/configs && \
    ln -sf /app/fatfish /usr/local/bin/fatfish

WORKDIR /app

ENV TZ=Asia/Shanghai \
    GOMEMLIMIT=360MiB \
    HOME=/tmp \
    XDG_CACHE_HOME=/tmp/.cache

USER 65532:65532

EXPOSE 6185 6199

STOPSIGNAL SIGTERM

HEALTHCHECK --interval=30s --timeout=3s --start-period=10s --retries=3 \
    CMD ["/app/fatfish", "healthcheck"]

ENTRYPOINT ["/app/fatfish"]
CMD ["serve", "-c", "/app/configs/fatfish.yaml"]

# ================= Stage 2: Native Cross-Compile Builder =================
# Uses $BUILDPLATFORM so Go cross-compiles natively without QEMU emulation.
FROM --platform=$BUILDPLATFORM ${GO_IMAGE} AS builder

WORKDIR /src

RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=bind,source=go.mod,target=go.mod \
    --mount=type=bind,source=go.sum,target=go.sum \
    go mod download -x

COPY . .

ARG TARGETOS=linux
ARG TARGETARCH=amd64

RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} \
    go build -trimpath -ldflags="-s -w" -o /out/fatfish ./cmd/fatfish

# ================= Stage 3: Self-Contained Production Image =================
FROM runtime-base AS runtime

COPY --from=builder /out/fatfish /app/fatfish
COPY assets/fonts/ /app/assets/fonts/
COPY configs/fatfish.example.yaml /app/configs/fatfish.example.yaml
COPY configs/personas/example.md /app/configs/personas/example.md

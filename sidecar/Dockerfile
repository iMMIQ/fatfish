# syntax=docker/dockerfile:1

ARG ALPINE_IMAGE=alpine:3.23

FROM ${ALPINE_IMAGE}

ARG ALPINE_MIRROR=""

RUN if [ -n "${ALPINE_MIRROR}" ]; then \
      sed -i -E "s|https?://dl-cdn.alpinelinux.org|${ALPINE_MIRROR}|g" /etc/apk/repositories; \
    fi && \
    apk add --no-cache ca-certificates tzdata python3 yt-dlp ffmpeg py3-pillow py3-urllib3 py3-pysocks && \
    addgroup -g 65532 -S nonroot && \
    adduser -u 65532 -S -G nonroot -H -D nonroot

WORKDIR /app
COPY social_extractor.py /app/social_extractor.py

ENV TZ=Asia/Shanghai \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    HOME=/tmp \
    XDG_CACHE_HOME=/tmp/.cache \
    HOST=0.0.0.0 \
    PORT=6186

USER 65532:65532

EXPOSE 6186

STOPSIGNAL SIGTERM

HEALTHCHECK --interval=30s --timeout=3s --start-period=5s --retries=3 \
    CMD ["sh", "-c", "http_proxy= https_proxy= HTTP_PROXY= HTTPS_PROXY= wget -q --spider -T 2 http://127.0.0.1:${PORT:-6186}/healthz"]

ENTRYPOINT ["python3", "/app/social_extractor.py"]

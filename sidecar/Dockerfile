# syntax=docker/dockerfile:1

FROM alpine:3.23

RUN apk add --no-cache ca-certificates tzdata python3 yt-dlp ffmpeg py3-pillow

WORKDIR /app
COPY social_extractor.py /app/social_extractor.py

ENV TZ=Asia/Shanghai \
    PYTHONUNBUFFERED=1 \
    HOST=0.0.0.0 \
    PORT=6186

EXPOSE 6186

HEALTHCHECK --interval=30s --timeout=3s --start-period=5s --retries=3 \
    CMD python3 -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:6186/healthz', timeout=2)" || exit 1

ENTRYPOINT ["python3", "/app/social_extractor.py"]

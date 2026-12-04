FROM golang:1.27-alpine AS builder

WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download

COPY . .

RUN mkdir /out \
    && CGO_ENABLED=0 go build -o /out/scheduler ./cmd/scheduler \
    && CGO_ENABLED=0 go build -o /out/cli ./cmd/cli

# ── runtime ──────────────────────────────────────────────────────────────────
FROM alpine:3.20

# mwader/static-ffmpeg provides a statically linked ffmpeg with all codecs
# including libfdk_aac, which the Alpine package omits due to licensing.
COPY --from=mwader/static-ffmpeg:latest /ffmpeg /usr/local/bin/ffmpeg
COPY --from=mwader/static-ffmpeg:latest /ffprobe /usr/local/bin/ffprobe
RUN apk add --no-cache ca-certificates

# Pull caddy binary from official image
COPY --from=caddy:alpine /usr/bin/caddy /usr/bin/caddy

WORKDIR /app
COPY --from=builder /out/scheduler /app/scheduler
COPY --from=builder /out/cli /app/cli
COPY Caddyfile /app/Caddyfile
COPY cmd/scheduler/static /app/static

COPY entrypoint.sh /app/entrypoint.sh
RUN chmod +x /app/entrypoint.sh

RUN mkdir -p /tmp/hls

EXPOSE 80

CMD ["/app/entrypoint.sh"]

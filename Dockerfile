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

RUN apk add --no-cache ffmpeg ca-certificates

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

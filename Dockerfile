FROM golang:1.23-bookworm AS builder

WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download

COPY . .

RUN CGO_ENABLED=0 go build -o /out/scheduler ./cmd/scheduler
RUN CGO_ENABLED=0 go build -o /out/cli ./cmd/cli

# ── runtime ──────────────────────────────────────────────────────────────────
FROM alpine:3.20

RUN apk add --no-cache ffmpeg curl

# Install Caddy
RUN curl -fsSL "https://caddyserver.com/api/download?os=linux&arch=amd64" -o /usr/local/bin/caddy \
    && chmod +x /usr/local/bin/caddy

WORKDIR /app
COPY --from=builder /out/scheduler /app/scheduler
COPY --from=builder /out/cli /app/cli
COPY Caddyfile /app/Caddyfile

RUN mkdir -p /tmp/hls

EXPOSE 80

CMD ["/app/scheduler"]

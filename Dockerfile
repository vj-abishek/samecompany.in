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

WORKDIR /app
COPY --from=builder /out/scheduler /app/scheduler
COPY --from=builder /out/cli /app/cli
RUN mkdir -p /tmp/hls

EXPOSE 80

CMD ["/app/scheduler"]

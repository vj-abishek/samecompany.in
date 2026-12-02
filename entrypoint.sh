#!/bin/sh
set -e
caddy start --config /app/Caddyfile --adapter caddyfile
exec /app/scheduler

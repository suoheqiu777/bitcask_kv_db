# ── build stage ──────────────────────────────────────────────────────────────
FROM golang:1.21-alpine AS builder

WORKDIR /src

# cache dependencies first

COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -o /rosedb-server ./cmd/server

# ── runtime stage ─────────────────────────────────────────────────────────────
FROM alpine:3.19

RUN adduser -D -u 1000 rosedb
WORKDIR /app

COPY --from=builder /rosedb-server .

RUN mkdir -p /data && chown rosedb:rosedb /data
VOLUME ["/data"]
ENV ROSEDB_DIR=/data

USER rosedb
ENTRYPOINT ["/app/rosedb-server"]

FROM golang:1.25-alpine AS builder
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/ ./cmd/server ./cmd/shardctl

FROM alpine:3.22
RUN addgroup -S wallet && adduser -S -G wallet wallet && mkdir -p /data && chown wallet:wallet /data
COPY --from=builder /out/server /usr/local/bin/wallet-service
COPY --from=builder /out/shardctl /usr/local/bin/wallet-shardctl
USER wallet
ENTRYPOINT ["/usr/local/bin/wallet-service"]

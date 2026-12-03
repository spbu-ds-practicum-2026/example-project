FROM golang:1.25-alpine AS builder
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ARG COMMAND=server
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/service ./cmd/${COMMAND}

FROM alpine:3.22
RUN addgroup -S wallet && adduser -S -G wallet wallet && mkdir -p /data && chown wallet:wallet /data
COPY --from=builder /out/service /usr/local/bin/wallet-service
USER wallet
ENTRYPOINT ["/usr/local/bin/wallet-service"]

FROM registry.hamdocker.ir/matfa/docker-images/golang:1.25.0 AS builder

RUN apt-get update && apt-get install -y git ca-certificates tzdata && rm -rf /var/lib/apt/lists/*

WORKDIR /app

ENV GOPROXY=https://mirror.abrha.net/repository/go/,direct

COPY src/go.mod src/go.sum ./

RUN go mod download

COPY src/ .

RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build \
    -ldflags="-w -s -extldflags '-static'" \
    -a -installsuffix cgo \
    -o mavlink-device-router-service \
    ./cmd/relay-router/main.go

RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build \
    -ldflags="-w -s -extldflags '-static'" \
    -a -installsuffix cgo \
    -o migrate \
    ./cmd/migrate

COPY config/config.*.yaml ./config/
RUN rm -f ./config/config.local.yaml

FROM registry.hamdocker.ir/matfa/docker-images/alpine:3.20-tools

COPY --from=builder /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=builder /usr/share/zoneinfo /usr/share/zoneinfo

WORKDIR /app

COPY --from=builder /app/mavlink-device-router-service .
COPY --from=builder /app/migrate .
COPY --from=builder /app/migrations ./migrations
COPY --from=builder /app/config ./config

# Must match server.internal_port in config.{env}.yaml (deploy default: 50051).
EXPOSE 5761

CMD ["./mavlink-device-router-service"]

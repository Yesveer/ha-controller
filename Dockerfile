# ── Stage 1: build Go binary ──────────────────────────────────────────────────
FROM golang:1.22-alpine AS builder

RUN apk add --no-cache git ca-certificates
WORKDIR /app
COPY go.mod ./
COPY . .
RUN go mod tidy && go mod download
RUN CGO_ENABLED=0 GOOS=linux go build -a \
    -ldflags '-extldflags "-static"' \
    -o ha-controller ./cmd/

# ── Stage 2: runtime — Alpine + Helm (for postgres chart deployment) ──────────
FROM alpine:3.19

RUN apk add --no-cache ca-certificates bash curl tar
RUN curl -fsSL https://get.helm.sh/helm-v3.16.0-linux-amd64.tar.gz -o /tmp/helm.tar.gz && \
    tar xz -C /tmp -f /tmp/helm.tar.gz && \
    mv /tmp/linux-amd64/helm /usr/local/bin/helm && \
    rm -rf /tmp/helm.tar.gz /tmp/linux-amd64
RUN curl -fsSL https://dl.k8s.io/release/v1.29.3/bin/linux/amd64/kubectl -o /usr/local/bin/kubectl && \
    chmod +x /usr/local/bin/kubectl

COPY --from=builder /app/ha-controller /usr/local/bin/ha-controller

# Postgres Helm chart + standby values
COPY postgres-chart/      /app/charts/postgres/
COPY values-standby.yaml  /app/charts/values-standby.yaml

# ha-controller Helm chart — bundled for auto-deploying onto new clusters
COPY helm/                /app/charts/ha-controller/

EXPOSE 8080

ENTRYPOINT ["/usr/local/bin/ha-controller"]

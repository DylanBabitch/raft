# Build stage
FROM golang:1.27 AS builder
WORKDIR /app

COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -o /raftd ./cmd/raftd

# Runtime stage
FROM alpine:latest
WORKDIR /app
COPY --from=builder /raftd /usr/local/bin/raftd

# 5000 raft, 8080 http
EXPOSE 5000 8080
ENTRYPOINT ["raftd"]
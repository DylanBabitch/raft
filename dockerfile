# Build stage
FROM golang:1.23-alpine AS builder
WORKDIR /app

COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -o /raftd ./cmd/raftd

# Runtime stage
FROM alpine:latest
WORKDIR /app
COPY --from=builder /raftd /usr/local/bin/raftd

EXPOSE 5000
ENTRYPOINT ["raftd"]
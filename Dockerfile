# Build stage
FROM golang:1.21-alpine AS builder

WORKDIR /app

# Install protoc and protoc-gen-go
RUN apk add --no-cache protobuf && \
    go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.31.0

# Copy go mod and source code first
COPY go.mod ./
COPY . .

# Generate protobuf Go code
RUN protoc --go_out=. --go_opt=paths=source_relative proto/logpb/log.proto

# Pin protobuf runtime + add ClickHouse driver, then tidy
RUN go get google.golang.org/protobuf@v1.31.0 && \
    go get github.com/ClickHouse/clickhouse-go/v2@v2.29.0 && \
    go mod tidy && go mod download && go mod verify

# Build the application
RUN CGO_ENABLED=0 GOOS=linux go build -v -a -installsuffix cgo -o log-service .

# Runtime stage
FROM alpine:latest

RUN apk --no-cache add ca-certificates

WORKDIR /root/

# Copy the binary from builder
COPY --from=builder /app/log-service .

# Expose port
EXPOSE 8080

# Run the application
CMD ["./log-service"]

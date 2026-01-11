FROM golang:1.21-alpine AS builder

WORKDIR /app

# Copy go mod files
COPY go.mod ./
COPY go.sum ./
RUN go mod download

# Copy source code
COPY . .

# Build the application (Sarama doesn't require CGO)
RUN CGO_ENABLED=0 GOOS=linux go build -o /app/syncwrite ./main.go

FROM alpine:latest

RUN apk --no-cache add ca-certificates

WORKDIR /root/

COPY --from=builder /app/syncwrite .

EXPOSE 8080

CMD ["./syncwrite"]

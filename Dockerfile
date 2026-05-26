FROM golang:1.22-alpine AS builder
WORKDIR /app
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -o /broker ./cmd/broker

FROM alpine:3.19
RUN apk --no-cache add ca-certificates
WORKDIR /app
COPY --from=builder /broker /app/broker
COPY web/static ./web/static
EXPOSE 50051 8080
ENTRYPOINT ["/app/broker"]

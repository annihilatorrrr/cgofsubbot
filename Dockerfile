FROM golang:1.27.4-alpine3.24 AS builder
WORKDIR /cgofsubbot
RUN apk add --no-cache ca-certificates
COPY . .
RUN go build -trimpath -ldflags="-w -s" .
FROM scratch
COPY --from=builder /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=builder /cgofsubbot/cgofsubbot /cgofsubbot
ENTRYPOINT ["/cgofsubbot"]

# Build
FROM golang:1.22-alpine AS build
WORKDIR /src
RUN apk add --no-cache git
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/kafka-es-bridge .

# Run
FROM alpine:3.19
RUN apk add --no-cache ca-certificates
COPY --from=build /out/kafka-es-bridge /usr/local/bin/kafka-es-bridge
USER nobody
ENTRYPOINT ["/usr/local/bin/kafka-es-bridge"]

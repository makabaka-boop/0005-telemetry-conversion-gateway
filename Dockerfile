# Multi-architecture build (linux/arm64 and linux/amd64)
# Build stage
FROM --platform=$BUILDPLATFORM golang:1.22-alpine AS build
ARG TARGETOS
ARG TARGETARCH
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} go build -o /out/server ./cmd/server

# Runtime stage
FROM --platform=$TARGETPLATFORM alpine:3.20
RUN apk add --no-cache ca-certificates && mkdir -p /data/bad /data/uploads
WORKDIR /app
COPY --from=build /out/server /app/server
EXPOSE 8080
ENTRYPOINT ["/app/server"]

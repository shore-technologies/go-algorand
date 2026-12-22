# Build from the repository root:
#   docker build -f cmd/blockproxy/Dockerfile -t blockproxy .
FROM golang:1.27 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
# The proxy has no cgo dependencies, so the binary is static.
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /blockproxy ./cmd/blockproxy

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /blockproxy /blockproxy
EXPOSE 8080
ENTRYPOINT ["/blockproxy"]

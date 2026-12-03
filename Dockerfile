# syntax=docker/dockerfile:1
FROM --platform=$BUILDPLATFORM golang:1.27 AS build
ARG TARGETOS TARGETARCH VERSION=dev
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH \
    go build -trimpath -ldflags "-s -w -X main.version=${VERSION}" -o /out/runnerd ./cmd/runnerd

FROM gcr.io/distroless/static-debian12
COPY --from=build /out/runnerd /usr/local/bin/runnerd
ENTRYPOINT ["/usr/local/bin/runnerd"]
CMD ["serve"]

ARG MC_VERSION=RELEASE.2025-08-13T08-35-41Z

FROM golang:1.24.8-bookworm AS builder
ARG MC_VERSION
ARG TARGETARCH
WORKDIR /src
RUN git clone --depth 1 --branch "${MC_VERSION}" https://github.com/minio/mc.git . \
    && CGO_ENABLED=0 GOOS=linux GOARCH=${TARGETARCH} \
       go build -trimpath -ldflags "-s -w" -o /out/mc .

FROM alpine:3.21.3
RUN apk add --no-cache ca-certificates
COPY --from=builder /out/mc /usr/local/bin/mc
ENTRYPOINT ["/usr/local/bin/mc"]

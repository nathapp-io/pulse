# Builds either binary from the same source: --build-arg ROLE=prober|viewer.
#
FROM gcr.io/distroless/static:nonroot AS runtime-data

# The build stage pins Go 1.21 on purpose: that is the module's declared floor, so
# a broken floor claim fails here rather than in someone else's CI.
FROM --platform=$BUILDPLATFORM golang:1.21-alpine AS build

ARG ROLE=prober
ARG TARGETOS=linux
ARG TARGETARCH
# Release version, stamped into the binary and reported at startup and by /metrics.
ARG VERSION=0.2.2-dev

WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .

RUN CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH:-$(go env GOARCH)} \
    go build -trimpath \
      -ldflags="-s -w -X pulse/internal/build.Version=${VERSION}" \
      -o /out/rootfs/usr/local/bin/pulse ./cmd/${ROLE}

COPY --from=runtime-data /etc/ssl/certs/ca-certificates.crt /out/rootfs/etc/ssl/certs/ca-certificates.crt
# Keep parent directories root-owned and searchable. Docker initializes an
# empty SQLite volume from the ownership of /var/lib/pulse in the image.
RUN cd /out/rootfs && mkdir -p var/lib/pulse home/nonroot tmp && \
    chown 65532:65532 var/lib/pulse home/nonroot && chmod 1777 tmp && \
    chmod 0444 etc/ssl/certs/ca-certificates.crt && chmod 0555 usr/local/bin/pulse

# Standalone toolbox for an explicitly requested Kubernetes ephemeral container.
FROM alpine:3.24 AS debug
RUN apk add --no-cache ca-certificates curl bind-tools
USER 65532:65532
CMD ["/bin/sh"]

FROM scratch AS production
ENV SSL_CERT_FILE=/etc/ssl/certs/ca-certificates.crt
COPY --from=build /out/rootfs /
COPY --from=runtime-data /usr/share/zoneinfo /usr/share/zoneinfo
COPY --from=runtime-data /etc/passwd /etc/group /etc/

WORKDIR /home/nonroot
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/pulse"]

# Image carrying htc-collector and htc-negotiator, published as
# ghcr.io/bbockelm/golang-collector.
#
# The daemons run under condor_master, so a pool deploying them keeps its own
# HTCondor image (e.g. htcondor/cm) and copies the binary in from this one with
# an init container. The runtime base has no shell or cp; the binary copies
# itself:
#
#   initContainers:
#   - name: htc-collector
#     image: ghcr.io/bbockelm/golang-collector:vX.Y.Z
#     args: ["-install", "/opt/htc-collector/htc-collector"]
#     volumeMounts: [{name: htc-collector, mountPath: /opt/htc-collector}]
#
# and the HTCondor container mounts the same emptyDir and sets
# COLLECTOR = /opt/htc-collector/htc-collector.

# Cross-compiled on the build platform rather than emulated (pure Go, no cgo).
FROM --platform=$BUILDPLATFORM golang:1.27 AS build

ARG TARGETOS
ARG TARGETARCH
ARG VERSION=dev

WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} GOWORK=off \
    go build -trimpath -buildvcs=false -ldflags="-s -w -X main.version=${VERSION}" \
    -o /out/htc-collector ./cmd/golang-collector && \
    CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} GOWORK=off \
    go build -trimpath -buildvcs=false -ldflags="-s -w -X main.version=${VERSION}" \
    -o /out/htc-negotiator ./cmd/golang-negotiator

FROM gcr.io/distroless/static-debian12:nonroot

COPY --from=build /out/htc-collector /usr/local/sbin/htc-collector
COPY --from=build /out/htc-negotiator /usr/local/sbin/htc-negotiator

USER nonroot:nonroot
ENTRYPOINT ["/usr/local/sbin/htc-collector"]
CMD ["-version"]

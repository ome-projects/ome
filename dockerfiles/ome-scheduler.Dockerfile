# Both scheduler builds use the same OMEGangPack plugin. Keep the default
# binary and entrypoint for clusters on Kubernetes 1.35 and 1.36.
ARG GO_BUILDER_IMAGE=golang:1.26
FROM ${GO_BUILDER_IMAGE} AS builder
WORKDIR /workspace/scheduler

COPY scheduler/go.mod scheduler/go.sum scheduler/kube137.mod scheduler/kube137.sum ./
RUN --mount=type=cache,target=/go/pkg/mod \
    go mod download && go mod download -modfile=kube137.mod

COPY scheduler/ ./
ARG TARGETOS
ARG TARGETARCH
RUN --mount=type=cache,target=/root/.cache/go-build \
    --mount=type=cache,target=/go/pkg/mod \
    export CGO_ENABLED=0 GOOS=${TARGETOS:-linux} GOARCH=${TARGETARCH} && \
    go build -trimpath -ldflags="-s -w" -o /ome-scheduler ./cmd/ome-scheduler && \
    go build -mod=readonly -modfile=kube137.mod -tags=kube137 -trimpath -ldflags="-s -w" -o /ome-scheduler-kube137 ./cmd/ome-scheduler-kube137 && \
    sha256sum /ome-scheduler /ome-scheduler-kube137 && wc -c /ome-scheduler /ome-scheduler-kube137

FROM scratch
COPY --from=builder /ome-scheduler /ome-scheduler
COPY --from=builder /ome-scheduler-kube137 /ome-scheduler-kube137
USER 65532:65532
# Run the copied, target-platform executables as their runtime user. Scratch
# has no shell; the exec form also catches an unexpected dynamic dependency.
RUN ["/ome-scheduler", "--version"]
RUN ["/ome-scheduler-kube137", "--version"]
ENTRYPOINT ["/ome-scheduler"]

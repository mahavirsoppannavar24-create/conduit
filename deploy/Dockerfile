# Build from the repository root:
#
#   docker build -f deploy/Dockerfile --build-arg VERSION=1.0.0 -t conduit .
#
# The image holds both binaries, conduitd (the default entrypoint) and
# conduitctl, and no configuration: mount a directory with conduit.yaml, the
# schema and the pipelines at /etc/conduit.

FROM golang:1.27 AS build
WORKDIR /src

# Dependencies first, so source changes do not invalidate this layer.
COPY go.mod go.sum ./
RUN go mod download

COPY . .
ARG VERSION=dev
ENV CGO_ENABLED=0
RUN mkdir /out && go build -trimpath \
        -ldflags "-s -w -X github.com/conduitsync/conduit/internal/version.Version=${VERSION}" \
        -o /out/ ./cmd/...

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/conduitd /out/conduitctl /usr/local/bin/
USER 65532:65532
EXPOSE 18300 18301
ENTRYPOINT ["/usr/local/bin/conduitd"]
CMD ["run", "--config", "/etc/conduit/conduit.yaml"]

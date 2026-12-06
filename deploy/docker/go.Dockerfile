# syntax=docker/dockerfile:1
# Go services, one target each (build context: repo root):
#   docker build -f deploy/docker/go.Dockerfile --target assignment -t abplatform/assignment .
#   ... --target sink | --target resultsapi
# Static binaries (CGO off) on distroless/static, running as uid 65532.
# resultsapi also carries the built dashboard and serves it at / (-static).

FROM golang:1.27.4 AS build
WORKDIR /src
ENV CGO_ENABLED=0 GOFLAGS=-trimpath
# Module files first, so dependency downloads are cached apart from the code.
COPY go.work ./
COPY proto/go.mod proto/go.sum proto/
COPY sdk/go/go.mod sdk/go/go.sum sdk/go/
COPY assignment/go.mod assignment/go.sum assignment/
COPY sink/go.mod sink/go.sum sink/
COPY resultsapi/go.mod resultsapi/go.sum resultsapi/
# Every module in go.work must be present, even the ones not built here.
COPY guardrails/go.mod guardrails/go.sum guardrails/
COPY replay/go.mod replay/go.sum replay/
RUN --mount=type=cache,target=/go/pkg/mod go mod download
COPY proto proto
COPY sdk sdk
COPY assignment assignment
COPY sink sink
COPY resultsapi resultsapi
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    mkdir -p /out/empty && \
    go build -ldflags="-s -w" -o /out/assignment ./assignment/cmd/assignment && \
    go build -ldflags="-s -w" -o /out/sink ./sink/cmd/sink && \
    go build -ldflags="-s -w" -o /out/resultsapi ./resultsapi/cmd/resultsapi && \
    go build -ldflags="-s -w" -o /out/emit ./sink/cmd/emit && \
    go build -ldflags="-s -w" -o /out/pqcheck ./sink/cmd/pqcheck && \
    go build -ldflags="-s -w" -o /out/assign ./sdk/go/cmd/assign

FROM node:26-alpine AS dashboard
WORKDIR /dashboard
COPY dashboard/package.json dashboard/package-lock.json ./
RUN --mount=type=cache,target=/root/.npm npm ci --no-audit --no-fund
COPY dashboard ./
RUN npm run build

FROM gcr.io/distroless/static-debian13:nonroot AS assignment
COPY --from=build /out/assignment /usr/local/bin/assignment
USER 65532:65532
EXPOSE 8090 9090
ENTRYPOINT ["/usr/local/bin/assignment"]

FROM gcr.io/distroless/static-debian13:nonroot AS sink
COPY --from=build /out/sink /usr/local/bin/sink
# The Parquet root; a volume mounted here starts out owned by the image user.
COPY --from=build --chown=65532:65532 /out/empty /data/events
USER 65532:65532
EXPOSE 9102
ENTRYPOINT ["/usr/local/bin/sink", "-out", "/data/events"]

FROM gcr.io/distroless/static-debian13:nonroot AS resultsapi
COPY --from=build /out/resultsapi /usr/local/bin/resultsapi
COPY --from=dashboard /dashboard/dist /srv/dashboard
USER 65532:65532
EXPOSE 8091
ENTRYPOINT ["/usr/local/bin/resultsapi", "-static", "/srv/dashboard"]

# Go helpers the Python image needs (simulator --mode kafka, pqcheck).
FROM scratch AS helpers
COPY --from=build /out/emit /out/pqcheck /out/assign /

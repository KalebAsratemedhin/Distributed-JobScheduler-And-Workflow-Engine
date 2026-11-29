# syntax=docker/dockerfile:1

# One image with every binary (api, scheduler, worker, migrate, chaos);
# docker-compose picks the binary with `command`. One build, one cache, and
# every service is guaranteed to run the same version of the code.

# --- build ---
FROM golang:1.27-alpine AS build
WORKDIR /src

# Dependencies first, so editing code doesn't re-download modules.
COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download

COPY . .
# CGO off: static binaries that run on distroless/static (no libc).
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/ ./cmd/...

# --- run ---
# distroless/static: no shell, no package manager, runs as non-root.
FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/ /usr/local/bin/
USER nonroot:nonroot

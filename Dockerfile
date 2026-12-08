# syntax=docker/dockerfile:1.7
# Image of the opngw node agent (ADR-0004, ADR-0057): distroless, non-root, no shell.
#   docker build -t opngw/agent .
# One image for every role: `run` (runner, needs the Docker Engine socket of the host via
# group_add), `storage` and `database`. Multi-arch: docker buildx build --platform linux/amd64,linux/arm64 …

ARG RUST_IMAGE=rust:1.100-bookworm
ARG RUNTIME_IMAGE=gcr.io/distroless/cc-debian12:nonroot
# buildctl for image builds of hosted applications.
ARG BUILDKIT_IMAGE=moby/buildkit:v0.20.0

FROM ${BUILDKIT_IMAGE} AS buildkit

FROM ${RUST_IMAGE} AS build
# containerd-client generates its gRPC bindings with protoc at build time.
RUN apt-get update && apt-get install -y --no-install-recommends protobuf-compiler \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /src
# Small build machines: LTO and a single codegen unit need several GB of memory.
ARG CARGO_PROFILE_RELEASE_LTO=thin
ARG CARGO_PROFILE_RELEASE_CODEGEN_UNITS=1
ARG CARGO_BUILD_JOBS=0
ENV CARGO_PROFILE_RELEASE_LTO=${CARGO_PROFILE_RELEASE_LTO} \
    CARGO_PROFILE_RELEASE_CODEGEN_UNITS=${CARGO_PROFILE_RELEASE_CODEGEN_UNITS}
COPY . .
# Compose builds several images at once: one build at a time per cache (the Cargo registry is
# shared; each image has a target directory of its own).
RUN --mount=type=cache,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,target=/usr/local/cargo/git,sharing=locked \
    --mount=type=cache,target=/src/target,id=opngw-agent-target,sharing=locked \
    # Cargo reads CARGO_BUILD_JOBS (an ARG is in the environment here) and refuses 0: 0 means all cores.
    if [ "$CARGO_BUILD_JOBS" = "0" ]; then unset CARGO_BUILD_JOBS; fi; \
    cargo build --release --locked -p opngw-agent \
    && mkdir -p /out /dirs/var/lib/opngw-agent /dirs/var/lib/opngw-storage \
        /dirs/var/lib/opngw-database /dirs/var/lib/opngw-bindings /dirs/var/lib/opngw-objects \
        /dirs/var/lib/opngw-dns \
    && cp target/release/opngw-agent /out/

# workerd for isolate hosts (opngw ADR-0086): its own image, `docker build --target workerd`, so
# runner images stay small. Release binaries from npm, pinned by version and SHA-256 per arch.
FROM --platform=$BUILDPLATFORM debian:bookworm-slim AS workerd-download
ARG WORKERD_VERSION=1.20261113.1
ARG TARGETARCH
RUN apt-get update && apt-get install -y --no-install-recommends curl ca-certificates \
    && rm -rf /var/lib/apt/lists/*
RUN case "$TARGETARCH" in \
      amd64) pkg=linux-64; sum=754d8e9f3e21e0bae048ed8dc2f9fe3f3ea25326ac7d8ab24436319812502f19 ;; \
      arm64) pkg=linux-arm64; sum=4abc6ce84f874005b8fb33017b238f90adbc43093ee65879a8f454e31a53aedc ;; \
      *) echo "unsupported architecture $TARGETARCH" >&2; exit 1 ;; \
    esac \
    && curl -fsSL -o /workerd.tgz \
       "https://registry.npmjs.org/@cloudflare/workerd-$pkg/-/workerd-$pkg-$WORKERD_VERSION.tgz" \
    && echo "$sum  /workerd.tgz" | sha256sum -c - \
    && tar -xzf /workerd.tgz -C / \
    && install -m 0755 /package/bin/workerd /workerd

FROM ${RUNTIME_IMAGE} AS workerd
LABEL org.opencontainers.image.source="https://github.com/benouarets-dev/opngw-agent" \
      org.opencontainers.image.description="workerd (Apache-2.0) for opngw isolate hosts" \
      org.opencontainers.image.licenses="Apache-2.0"
COPY --from=workerd-download /workerd /usr/local/bin/workerd
COPY NOTICE.workerd /usr/share/doc/workerd/NOTICE
USER 65534:65534
ENTRYPOINT ["/usr/local/bin/workerd"]

# git for build contexts on a Git server with its own CA (opngw [hosting] repository_ca_file):
# the runner fetches those itself. A fixed version from a fixed Debian snapshot (the package
# signatures are checked; bump version and snapshot together), copied with the libraries the
# runtime image lacks.
FROM debian:bookworm-slim AS git
ARG DEBIAN_SNAPSHOT=20261201T000000Z
ARG GIT_VERSION=1:2.39.5-0+deb12u3
RUN rm -f /etc/apt/sources.list.d/* \
    && printf 'deb [check-valid-until=no] http://snapshot.debian.org/archive/debian/%s bookworm main\ndeb [check-valid-until=no] http://snapshot.debian.org/archive/debian-security/%s bookworm-security main\n' \
       "$DEBIAN_SNAPSHOT" "$DEBIAN_SNAPSHOT" >/etc/apt/sources.list \
    && apt-get update \
    && apt-get install -y --no-install-recommends "git=$GIT_VERSION" \
    && rm -rf /var/lib/apt/lists/*
# The runtime image has the C library and libgcc; everything else git and its HTTPS helper link
# against comes along.
RUN set -eu; mkdir -p /out/usr/local/bin /out/usr/lib/git-core /out/usr/share/git-core; \
    cp /usr/bin/git /out/usr/local/bin/git; \
    cp /usr/lib/git-core/git-remote-https /out/usr/lib/git-core/; \
    ln -s git-remote-https /out/usr/lib/git-core/git-remote-http; \
    cp -r /usr/share/git-core/templates /out/usr/share/git-core/; \
    for lib in $(ldd /usr/bin/git /usr/lib/git-core/git-remote-https | awk '/=> \//{print $3}' | sort -u); do \
      case "$(basename "$lib")" in \
        libc.so.*|libm.so.*|libpthread.so.*|libdl.so.*|librt.so.*|ld-linux*|libgcc_s.so.*) ;; \
        *) mkdir -p "/out$(dirname "$lib")"; cp -L "$lib" "/out$lib" ;; \
      esac; \
    done

FROM ${RUNTIME_IMAGE}
LABEL org.opencontainers.image.source="https://github.com/benouarets-dev/opngw-agent" \
      org.opencontainers.image.licenses="AGPL-3.0-only"
COPY --from=build /out/opngw-agent /usr/local/bin/opngw-agent
COPY --from=buildkit /usr/bin/buildctl /usr/local/bin/buildctl
COPY --from=git /out/ /
COPY --from=build --chown=65532:65532 /dirs/ /
USER nonroot
WORKDIR /var/lib/opngw-agent
ENTRYPOINT ["/usr/local/bin/opngw-agent"]
CMD ["run"]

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
        /dirs/var/lib/opngw-database /dirs/var/lib/opngw-bindings \
    && cp target/release/opngw-agent /out/

FROM ${RUNTIME_IMAGE}
LABEL org.opencontainers.image.source="https://github.com/benouarets-dev/opngw-agent" \
      org.opencontainers.image.licenses="AGPL-3.0-only"
COPY --from=build /out/opngw-agent /usr/local/bin/opngw-agent
COPY --from=buildkit /usr/bin/buildctl /usr/local/bin/buildctl
COPY --from=build --chown=65532:65532 /dirs/ /
USER nonroot
WORKDIR /var/lib/opngw-agent
ENTRYPOINT ["/usr/local/bin/opngw-agent"]
CMD ["run"]

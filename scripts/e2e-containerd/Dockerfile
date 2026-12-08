# The privileged e2e test of the containerd engine (scripts/e2e-containerd.sh): containerd, runc,
# the CNI plugins, tini, gVisor (runsc, run by runc's shim) and a registry from their pinned, hash-checked releases
# (scripts/containerd-pins.sh). The base matches the dev host's glibc, so the test binary built
# there runs here.
FROM docker.io/library/ubuntu:25.10@sha256:7cc5e35f6567ee8c66d2abb4aab0fd866669e6207c237c3a8f0947a5c7f17092
RUN apt-get update \
 && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
      ca-certificates curl iptables iproute2 jq openssl apache2-utils bzip2 \
 && rm -rf /var/lib/apt/lists/*
COPY containerd-pins.sh /tmp/pins.sh
RUN set -eu; . /tmp/pins.sh; \
    case "$(uname -m)" in x86_64) a=amd64; A=AMD64 ;; aarch64) a=arm64; A=ARM64 ;; *) exit 1 ;; esac; \
    get() { curl -fsSL -o "$1" "$2" && echo "$3  $1" | sha256sum -c -; }; \
    case "$a" in amd64) v=x86_64 ;; arm64) v=aarch64 ;; esac; \
    eval "c=\$CONTAINERD_SHA256_$A r=\$RUNC_SHA256_$A n=\$CNI_PLUGINS_SHA256_$A t=\$TINI_SHA256_$A g=\$REGISTRY_SHA256_$A s=\$GVISOR_SHA256_$A"; \
    get /tmp/containerd.tgz "https://github.com/containerd/containerd/releases/download/v${CONTAINERD_VERSION}/containerd-${CONTAINERD_VERSION}-linux-${a}.tar.gz" "$c"; \
    tar -C /usr/local -xzf /tmp/containerd.tgz; \
    get /usr/local/sbin/runc "https://github.com/opencontainers/runc/releases/download/v${RUNC_VERSION}/runc.${a}" "$r"; \
    chmod 755 /usr/local/sbin/runc; \
    get /tmp/cni.tgz "https://github.com/containernetworking/plugins/releases/download/v${CNI_PLUGINS_VERSION}/cni-plugins-linux-${a}-v${CNI_PLUGINS_VERSION}.tgz" "$n"; \
    mkdir -p /opt/cni/bin && tar -C /opt/cni/bin -xzf /tmp/cni.tgz; \
    mkdir -p /usr/libexec/opngw; \
    get /usr/libexec/opngw/tini "https://github.com/krallin/tini/releases/download/v${TINI_VERSION}/tini-static-${a}" "$t"; \
    chmod 755 /usr/libexec/opngw/tini; \
    get /tmp/gvisor.tar.bz2 "https://storage.googleapis.com/gvisor/releases/release/${GVISOR_RELEASE}/${v}/gvisor.tar.bz2" "$s"; \
    gv=/usr/local/lib/opngw/gvisor/${GVISOR_RELEASE}; mkdir -p "$gv"; \
    tar -C "$gv" -xjf /tmp/gvisor.tar.bz2 --no-same-owner; \
    ln -s "$gv/runsc" /usr/local/bin/runsc; \
    rm -f /tmp/gvisor.tar.bz2; \
    get /tmp/registry.tgz "https://github.com/distribution/distribution/releases/download/v${REGISTRY_VERSION}/registry_${REGISTRY_VERSION}_linux_${a}.tar.gz" "$g"; \
    tar -C /usr/local/bin -xzf /tmp/registry.tgz registry; \
    rm -f /tmp/*.tgz /tmp/pins.sh
COPY inside.sh /usr/local/bin/e2e-inside
ENTRYPOINT ["/usr/local/bin/e2e-inside"]

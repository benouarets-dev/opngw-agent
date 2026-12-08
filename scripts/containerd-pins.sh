# shellcheck shell=bash
# Pinned releases of the containerd engine (opngw ADR-0169 addendum, B2): one place for the
# versions and their SHA-256 sums, used by deploy/host/install-runner.sh and the privileged e2e
# test (scripts/e2e-containerd.sh). The sums are the ones the projects publish next to their
# release assets (*.sha256sum, *.sha256); a bump changes version and sums together.

CONTAINERD_VERSION="2.4.3" # github.com/containerd/containerd/releases
CONTAINERD_SHA256_AMD64="6dd3ba14eaf09019fc38e75a37943f1465d042044587919e3423214775c46f3c"
CONTAINERD_SHA256_ARM64="31c76b73c798aab4917ffd8664df0b97e9f378ad217b1edde81cc3bff1bcf19b"

RUNC_VERSION="1.6.0" # github.com/opencontainers/runc/releases (runc.sha256sum)
RUNC_SHA256_AMD64="84da88622bbfa6dcccf52262ef52e81847ff5831190be71fdc7db1358bd199a4"
RUNC_SHA256_ARM64="604f08e0fabd63a58853210cee48f1edd16aa79bbef15a1a7d8f07f9f4fe2f72"

CNI_PLUGINS_VERSION="1.10.0" # github.com/containernetworking/plugins/releases
CNI_PLUGINS_SHA256_AMD64="ce8603d6a1bd448efba5bd6dc44f38dce349f821aa57e1bb354b52628ebf1853"
CNI_PLUGINS_SHA256_ARM64="4f25d7f136be368746185fba6557d799cf3e1890f7556d450744ea20d300d68c"

# The minimal init for `Init: true` (Docker ships it as docker-init).
TINI_VERSION="0.19.0" # github.com/krallin/tini/releases (tini-static-*)
TINI_SHA256_AMD64="c5b0666b4cb676901f90dfcb37106783c5fe2077b04590973b885950611b30ee"
TINI_SHA256_ARM64="eae1d3aa50c48fb23b8cbdf4e369d0910dfc538566bfd09df89a774aa84a48b9"

# gVisor for `--sandbox gvisor`: runsc, which containerd's runc shim runs (scripts/opngw-runsc); the same
# release and sums as opngw's install.sh (stage A), so both engines run the same gVisor.
GVISOR_RELEASE="20261130.0" # storage.googleapis.com/gvisor/releases/release/<release>/<arch>/gvisor.tar.bz2
GVISOR_SHA256_AMD64="8a03eb66fc443b291538a7c296e71968c617856eaf647838d35b5d1bf7372db5"
GVISOR_SHA256_ARM64="5e386e3a10e19f37c960ff157e72518523ed3af67d2b4b9d9822b88412bb9c9f"

# Test only: the registry of the e2e test's private-registry cases.
REGISTRY_VERSION="3.1.3" # github.com/distribution/distribution/releases
REGISTRY_SHA256_AMD64="f5aab6783c3cadcb8b9631a21455d7fd5c51cc19beccdac810231c39cc6c12be"
REGISTRY_SHA256_ARM64="4dedb612b0efc4f73aad69fe767fd9c912a91e7f40c0dd92e71ecc2c11963f32"

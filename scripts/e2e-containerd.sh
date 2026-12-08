#!/usr/bin/env bash
# The privileged e2e test of the containerd engine (opngw ADR-0169 addendum, requirements 6 and
# 7): builds the agent's test binary, then runs its ignored `containerd::e2e` tests in a
# privileged container with containerd, runc, the CNI plugins and two TLS registries (one open,
# one with a login) seeded from the local Docker cache
# (scripts/e2e-containerd/). Privileged containers run only on the dev host, from the gate;
# never on a lab or production host.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

command -v docker >/dev/null || { echo "missing: docker" >&2; exit 1; }
command -v jq >/dev/null || { echo "missing: jq" >&2; exit 1; }

tests="$(cargo test -p opngw-agent --locked --no-run --message-format=json 2>/dev/null \
  | jq -r 'select(.reason == "compiler-artifact" and .profile.test and .target.name == "opngw-agent") | .executable' \
  | tail -n 1)"
[ -x "$tests" ] || { echo "the agent's test binary was not built" >&2; exit 1; }
# The agent itself: containerd's shim starts it as the log driver.
agent="$(cargo build -p opngw-agent --locked --message-format=json 2>/dev/null \
  | jq -r 'select(.reason == "compiler-artifact" and .target.name == "opngw-agent" and .executable != null) | .executable' \
  | tail -n 1)"
[ -x "$agent" ] || { echo "the agent was not built" >&2; exit 1; }

build=""
name="opngw-e2e-containerd-$$"
cleanup() {
  docker rm -f "$name" >/dev/null 2>&1 || true
  [ -z "$build" ] || rm -rf "$build"
}
trap cleanup EXIT

# The host firewall of opngw main (ADR-0072), run in the test container with the FORWARD hook:
# OPNGW_FIREWALL_SCRIPT, else the sibling checkout's, else origin/main of ~/Projects/opngw.
firewall="${OPNGW_FIREWALL_SCRIPT:-}"
if [ -z "$firewall" ]; then
  [ -n "$build" ] || build="$(mktemp -d)"
  firewall="$build/opngw-firewall"
  sibling="$ROOT/../opngw/deploy/host/opngw-firewall.sh"
  if [ -f "$sibling" ] && grep -q OPNGW_FIREWALL_HOOK "$sibling"; then
    cp "$sibling" "$firewall"
  else
    git -C "$HOME/Projects/opngw" show origin/main:deploy/host/opngw-firewall.sh >"$firewall"
  fi
fi
grep -q OPNGW_FIREWALL_HOOK "$firewall" || { echo "$firewall has no FORWARD hook (opngw main too old)" >&2; exit 1; }

# The test image, by digest, from the local Docker cache: the e2e pulls nothing from the internet
# (Docker Hub's rate limit). The cache is filled once (Docker Hub, else Google's mirror of it), the
# image of this platform saved once as an OCI archive; the test container seeds its registries
# from it.
IMAGE_DIGEST="sha256:a7dbc319b1438115a207e11930dc4bb3e643dcb3ec0bdd694bb36cd8fad289ec" # busybox 1.37.0
arch="$(case "$(uname -m)" in x86_64) echo amd64 ;; aarch64) echo arm64 ;; *) uname -m ;; esac)"
archive="${XDG_CACHE_HOME:-$HOME/.cache}/opngw-e2e/busybox-${IMAGE_DIGEST#sha256:}-$arch.tar"
if [ ! -s "$archive" ]; then
  mkdir -p "$(dirname "$archive")"
  cached=""
  for ref in docker.io/library/busybox mirror.gcr.io/library/busybox; do
    if docker image inspect "$ref@$IMAGE_DIGEST" >/dev/null 2>&1 \
      || docker pull -q --platform "linux/$arch" "$ref@$IMAGE_DIGEST" >/dev/null 2>&1; then
      cached="$ref@$IMAGE_DIGEST"
      break
    fi
  done
  [ -n "$cached" ] || { echo "the test image $IMAGE_DIGEST is not in the Docker cache and cannot be pulled" >&2; exit 1; }
  docker save --platform "linux/$arch" -o "$archive.partial" "$cached"
  mv "$archive.partial" "$archive"
fi

context="$ROOT/scripts/e2e-containerd"
tag="opngw-e2e-containerd:$(cat "$context/Dockerfile" "$context/inside.sh" scripts/containerd-pins.sh | sha256sum | cut -c1-16)"
if ! docker image inspect "$tag" >/dev/null 2>&1; then
  [ -n "$build" ] || build="$(mktemp -d)"
  cp "$context/Dockerfile" "$context/inside.sh" scripts/containerd-pins.sh "$build/"
  docker build -q -t "$tag" "$build" >/dev/null
fi

docker run --rm --name "$name" --privileged --cgroupns=private \
  -e OPNGW_E2E_FILTER -e OPNGW_E2E_REPEAT -e OPNGW_E2E_NOCAPTURE \
  ${OPNGW_E2E_CPUSET:+--cpuset-cpus="$OPNGW_E2E_CPUSET"} \
  --tmpfs /run --tmpfs /var/lib/containerd:exec \
  -v "$tests:/e2e/tests:ro" \
  -v "$agent:/e2e/opngw-agent:ro" \
  -v "$firewall:/e2e/opngw-firewall:ro" \
  -v "$ROOT/scripts/opngw-runsc:/e2e/opngw-runsc:ro" \
  -v "$archive:/e2e/image.tar:ro" \
  "$tag"

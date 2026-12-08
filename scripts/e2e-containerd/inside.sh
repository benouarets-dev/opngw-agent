#!/usr/bin/env bash
# Runs in the privileged test container: two TLS registries, an open one and one with a login,
# seeded with the test image from /e2e/image.tar (an OCI archive of the local Docker cache: nothing
# comes from the internet); containerd; then the ignored e2e tests of the test binary mounted at
# /e2e/tests.
set -euo pipefail
REGISTRY="registry.e2e:5000"
OPEN_REGISTRY="registry.e2e:5001"
USER_NAME="e2e"
# A throwaway login of this run's registry only.
PASSWORD="$(openssl rand -hex 16)"

work=/var/lib/e2e && mkdir -p "$work"
# The registry's name resolves in this container only.
echo "127.0.0.1 registry.e2e" >>/etc/hosts
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 1 \
  -subj "/CN=registry.e2e" -addext "subjectAltName=DNS:registry.e2e" \
  -keyout "$work/registry.key" -out "$work/registry.crt" 2>/dev/null
cp "$work/registry.crt" /usr/local/share/ca-certificates/registry-e2e.crt
update-ca-certificates >/dev/null
htpasswd -Bbn "$USER_NAME" "$PASSWORD" >"$work/htpasswd"
cat >"$work/registry.yml" <<YAML
version: 0.1
log: { level: error }
storage: { filesystem: { rootdirectory: $work/registry } }
http: { addr: 127.0.0.1:5000, tls: { certificate: $work/registry.crt, key: $work/registry.key } }
auth: { htpasswd: { realm: e2e, path: $work/htpasswd } }
YAML
registry serve "$work/registry.yml" >"$work/registry.log" 2>&1 &
cat >"$work/open.yml" <<YAML
version: 0.1
log: { level: error }
storage: { filesystem: { rootdirectory: $work/open } }
http: { addr: 127.0.0.1:5001, tls: { certificate: $work/registry.crt, key: $work/registry.key } }
YAML
registry serve "$work/open.yml" >"$work/open.log" 2>&1 &

# cgroup v2 allows no processes in a cgroup that delegates controllers: move this container's own
# processes into a leaf and delegate every controller (as Docker-in-Docker does).
mkdir -p /sys/fs/cgroup/init
controllers="$(sed -e 's/ / +/g' -e 's/^/+/' </sys/fs/cgroup/cgroup.controllers)"
delegated=0
for _ in 1 2 3 4 5; do
  while read -r pid; do echo "$pid" >/sys/fs/cgroup/init/cgroup.procs 2>/dev/null || true; done </sys/fs/cgroup/cgroup.procs
  if echo "$controllers" >/sys/fs/cgroup/cgroup.subtree_control 2>/dev/null; then delegated=1; break; fi
done
if [ "$delegated" != 1 ]; then
  echo "cannot delegate the cgroup controllers; left in the root cgroup:" >&2
  while read -r pid; do echo "  $pid $(tr '\0' ' ' </proc/"$pid"/cmdline 2>/dev/null)" >&2; done </sys/fs/cgroup/cgroup.procs
  exit 1
fi

# opngw's runsc next to the pinned one, as install-runner.sh installs it.
gv="$(dirname "$(readlink -f /usr/local/bin/runsc)")"
install -m 755 /e2e/opngw-runsc "$gv/opngw-runsc"
ln -sf "$gv/opngw-runsc" /usr/local/bin/opngw-runsc

containerd >"$work/containerd.log" 2>&1 &
for _ in $(seq 100); do [ -S /run/containerd/containerd.sock ] && break; sleep 0.1; done
[ -S /run/containerd/containerd.sock ] || { cat "$work/containerd.log"; exit 1; }

# The pool of application networks, isolated by opngw's host firewall on the FORWARD hook (the
# containerd engine's setup, ADR-0072 and ADR-0169 addendum).
OPNGW_TENANT_SUBNETS=10.234.0.0/16 OPNGW_FIREWALL_HOOK=FORWARD bash /e2e/opngw-firewall
export OPNGW_E2E_POOL=10.234.0.0/16
OPNGW_E2E_HOST_IP="$(ip -4 -o addr show eth0 | awk '{print $4}' | cut -d/ -f1)"
export OPNGW_E2E_HOST_IP

# Seed both registries with the archive's image of this platform (its manifest, config and
# layers over the registry API; no index, so no other platform's blobs are needed).
mkdir -p "$work/image" && tar -C "$work/image" -xf /e2e/image.tar
arch="$(case "$(uname -m)" in x86_64) echo amd64 ;; aarch64) echo arm64 ;; esac)"
manifest="$(jq -r --arg a "$arch" '[.manifests[] | select(.platform.os == "linux" and .platform.architecture == $a)][0].digest' "$work/image/index.json")"
blob() { echo "$work/image/blobs/sha256/${1#sha256:}"; }
[ -f "$(blob "$manifest")" ] || { echo "no linux/$arch image in /e2e/image.tar" >&2; exit 1; }
push() { # registry, curl options...
  local registry="$1" digest location
  shift
  local base="https://$registry/v2/e2e/busybox"
  for _ in $(seq 100); do
    [ "$(curl -s -o /dev/null -w '%{http_code}' "$@" "https://$registry/v2/")" = 200 ] && break
    sleep 0.1
  done
  for digest in $(jq -r '.config.digest, .layers[].digest' "$(blob "$manifest")"); do
    location="$(curl -fsS "$@" -X POST -D - -o /dev/null "$base/blobs/uploads/" \
      | tr -d '\r' | awk 'tolower($1) == "location:" {print $2}')"
    case "$location" in /*) location="https://$registry$location" ;; esac
    case "$location" in *\?*) location="$location&digest=$digest" ;; *) location="$location?digest=$digest" ;; esac
    curl -fsS "$@" -X PUT -H "Content-Type: application/octet-stream" \
      --data-binary "@$(blob "$digest")" "$location" >/dev/null
  done
  curl -fsS "$@" -X PUT -H "Content-Type: $(jq -r .mediaType "$(blob "$manifest")")" \
    --data-binary "@$(blob "$manifest")" "$base/manifests/1.37.0" >/dev/null
}
push "$OPEN_REGISTRY"
push "$REGISTRY" -u "$USER_NAME:$PASSWORD"

export OPNGW_E2E_CONTAINERD=/run/containerd/containerd.sock
export OPNGW_E2E_PUBLIC="$OPEN_REGISTRY/e2e/busybox:1.37.0@$manifest"
export OPNGW_E2E_PRIVATE="$REGISTRY/e2e/busybox:1.37.0"
export OPNGW_E2E_LOGIN="$USER_NAME:$PASSWORD"
status=0
# OPNGW_E2E_FILTER narrows the run to some cases, OPNGW_E2E_REPEAT runs them again (flakes),
# OPNGW_E2E_NOCAPTURE=1 shows what the cases print.
for _ in $(seq "${OPNGW_E2E_REPEAT:-1}"); do
  /e2e/tests "${OPNGW_E2E_FILTER:-containerd::e2e}" --ignored --test-threads=1 ${OPNGW_E2E_NOCAPTURE:+--nocapture} || { status=$?; break; }
done
if [ "$status" != 0 ]; then
  echo "--- containerd log (tail)"; tail -n 40 "$work/containerd.log"
  echo "--- registry logs (tail)"; tail -n 20 "$work/registry.log" "$work/open.log"
fi
exit "$status"

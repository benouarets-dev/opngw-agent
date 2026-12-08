#!/usr/bin/env bash
# Runs in the privileged test container: a TLS registry with a login, seeded with the public test
# image; containerd; then the ignored e2e tests of the test binary mounted at /e2e/tests.
set -euo pipefail
PUBLIC="docker.io/library/busybox:1.37.0@sha256:a7dbc319b1438115a207e11930dc4bb3e643dcb3ec0bdd694bb36cd8fad289ec"
REGISTRY="registry.e2e:5000"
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

containerd >"$work/containerd.log" 2>&1 &
for _ in $(seq 100); do [ -S /run/containerd/containerd.sock ] && break; sleep 0.1; done
[ -S /run/containerd/containerd.sock ] || { cat "$work/containerd.log"; exit 1; }

# The pool of application networks, isolated by opngw's host firewall on the FORWARD hook (the
# containerd engine's setup, ADR-0072 and ADR-0169 addendum).
OPNGW_TENANT_SUBNETS=10.234.0.0/16 OPNGW_FIREWALL_HOOK=FORWARD bash /e2e/opngw-firewall
export OPNGW_E2E_POOL=10.234.0.0/16
OPNGW_E2E_HOST_IP="$(ip -4 -o addr show eth0 | awk '{print $4}' | cut -d/ -f1)"
export OPNGW_E2E_HOST_IP

# Seed the registry with the public image's manifest of this platform (pushing the whole index
# would need every platform's blobs), in a namespace of its own.
arch="$(case "$(uname -m)" in x86_64) echo amd64 ;; aarch64) echo arm64 ;; esac)"
ctr -n seed images pull --platform "linux/$arch" "$PUBLIC" >/dev/null
manifest="$(ctr -n seed content get "${PUBLIC##*@}" \
  | jq -r --arg a "$arch" '.manifests[] | select(.platform.os == "linux" and .platform.architecture == $a) | .digest')"
single="docker.io/library/busybox@$manifest"
ctr -n seed images pull "$single" >/dev/null
ctr -n seed images tag "$single" "$REGISTRY/e2e/busybox:1.37.0" >/dev/null
ctr -n seed images push --user "$USER_NAME:$PASSWORD" "$REGISTRY/e2e/busybox:1.37.0" >/dev/null
for image in $(ctr -n seed images list -q); do ctr -n seed images remove "$image" >/dev/null; done
ctr namespaces remove seed >/dev/null 2>&1 || true

export OPNGW_E2E_CONTAINERD=/run/containerd/containerd.sock
export OPNGW_E2E_PUBLIC="$PUBLIC"
export OPNGW_E2E_PRIVATE="$REGISTRY/e2e/busybox:1.37.0"
export OPNGW_E2E_LOGIN="$USER_NAME:$PASSWORD"
status=0
/e2e/tests containerd::e2e --ignored --test-threads=1 || status=$?
if [ "$status" != 0 ]; then
  echo "--- containerd log (tail)"; tail -n 40 "$work/containerd.log"
  echo "--- registry log (tail)"; tail -n 20 "$work/registry.log"
fi
exit "$status"

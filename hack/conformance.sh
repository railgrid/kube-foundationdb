#!/usr/bin/env bash
# Upstream Kubernetes sig-api-machinery conformance against a k3s whose
# datastore is this shim: `make conformance-all K8S_VERSION=v1.37.4`.
#
# Starts the shim on 0.0.0.0:2380 (FoundationDB must be running: make
# fdb-start), runs k3s in Docker against it, then the official conformance
# image in k3s's network namespace. Needs Docker and privileged containers.
# The apiserver compacts every 10s to stress the shim's compaction path.
#
# Logs of the shim and of k3s go to $ARTIFACTS (default .conformance/).
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${root}"

K8S_VERSION="${K8S_VERSION:?K8S_VERSION is required, for example v1.37.4}"
CONFORMANCE_SKIP="${CONFORMANCE_SKIP:?CONFORMANCE_SKIP is required (the Makefile sets it)}"
ARTIFACTS="${ARTIFACTS:-${root}/.conformance}"
SHIM_PORT="${SHIM_PORT:-2380}"
name="k3s-conformance"
volume="k3s-conformance-kubeconfig"
mkdir -p "${ARTIFACTS}"

shim_pid=""
cleanup() {
  local rc=$?
  docker logs "${name}" > "${ARTIFACTS}/k3s-${K8S_VERSION}.log" 2>&1 || true
  docker rm -f "${name}" >/dev/null 2>&1 || true
  docker volume rm -f "${volume}" >/dev/null 2>&1 || true
  if [[ -n "${shim_pid}" ]]; then
    kill "${shim_pid}" 2>/dev/null || true
  fi
  exit "${rc}"
}
trap cleanup EXIT

# A directory per run: a k3s of another version must not find this one's data.
./bin/kube-foundationdb --listen-address "0.0.0.0:${SHIM_PORT}" --metrics-bind-address 0 \
  --fdb-directory "conformance-${K8S_VERSION}-$$" > "${ARTIFACTS}/shim-${K8S_VERSION}.log" 2>&1 &
shim_pid=$!
for _ in $(seq 1 30); do
  (exec 3<>"/dev/tcp/127.0.0.1/${SHIM_PORT}") 2>/dev/null && break
  if ! kill -0 "${shim_pid}" 2>/dev/null; then
    echo "the shim exited:" >&2
    cat "${ARTIFACTS}/shim-${K8S_VERSION}.log" >&2
    exit 1
  fi
  sleep 1
done

docker rm -f "${name}" >/dev/null 2>&1 || true
docker volume rm -f "${volume}" >/dev/null 2>&1 || true
docker run -d --name "${name}" --privileged \
  --add-host=host.docker.internal:host-gateway \
  -e K3S_DATASTORE_ENDPOINT="http://host.docker.internal:${SHIM_PORT}" \
  -e K3S_TOKEN=conformance \
  -v "${volume}:/etc/rancher/k3s" \
  "docker.io/rancher/k3s:${K8S_VERSION}-k3s1" server \
  --kube-apiserver-arg=etcd-compaction-interval=10s \
  --disable=coredns,servicelb,traefik,local-storage,metrics-server \
  --disable-network-policy >/dev/null

ready=""
for _ in $(seq 1 90); do
  if docker exec "${name}" kubectl get --raw /readyz >/dev/null 2>&1; then
    ready=yes
    break
  fi
  sleep 2
done
if [[ -z "${ready}" ]]; then
  echo "k3s ${K8S_VERSION} did not become ready on the shim" >&2
  docker logs "${name}" 2>&1 | tail -100 >&2
  exit 1
fi
echo "== k3s ${K8S_VERSION} ready on FoundationDB"

docker run --rm --name "${name}-run" \
  --network "container:${name}" \
  -e KUBECONFIG="/etc/rancher/k3s/k3s.yaml" \
  -e E2E_FOCUS="sig-api-machinery" \
  -e E2E_SKIP="${CONFORMANCE_SKIP}" \
  -v "${volume}:/etc/rancher/k3s:ro" \
  --entrypoint /usr/local/bin/kubeconformance \
  "registry.k8s.io/conformance:${K8S_VERSION}"

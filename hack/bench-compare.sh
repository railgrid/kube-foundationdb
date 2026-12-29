#!/usr/bin/env bash
# Runs test/bench against the shim and against a real etcd on the same
# machine: `make bench-compare`. Informational: shared machines are noisy, so
# read the numbers as indicative, never as a regression gate.
#
# FoundationDB must be running (make fdb-start) and the shim built. etcd is
# downloaded into .etcd/ of the checkout.
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${root}"

ETCD_VERSION="${ETCD_VERSION:-v3.7.5}"
SHIM_PORT="${SHIM_PORT:-23791}"
ETCD_PORT="${ETCD_PORT:-22379}"
ETCD_PEER_PORT="${ETCD_PEER_PORT:-22380}"
work="$(mktemp -d)"

pids=()
cleanup() {
  for pid in "${pids[@]}"; do
    kill "${pid}" 2>/dev/null || true
  done
  rm -rf "${work}"
}
trap cleanup EXIT

wait_for_port() {
  for _ in $(seq 1 30); do
    (exec 3<>"/dev/tcp/127.0.0.1/$1") 2>/dev/null && return 0
    sleep 1
  done
  echo "$2 did not start; log:" >&2
  cat "$3" >&2
  return 1
}

os="$(uname -s | tr '[:upper:]' '[:lower:]')"
case "$(uname -m)" in
  x86_64) arch=amd64 ;;
  aarch64 | arm64) arch=arm64 ;;
  *) echo "unsupported architecture $(uname -m)" >&2; exit 1 ;;
esac
etcd_dir="${root}/.etcd/${ETCD_VERSION}"
if [[ ! -x "${etcd_dir}/etcd" ]]; then
  mkdir -p "${etcd_dir}"
  base="https://github.com/etcd-io/etcd/releases/download/${ETCD_VERSION}"
  if [[ "${os}" == linux ]]; then
    curl -fsSL --retry 3 -o "${work}/etcd.tar.gz" "${base}/etcd-${ETCD_VERSION}-${os}-${arch}.tar.gz"
    tar -xzf "${work}/etcd.tar.gz" -C "${etcd_dir}" --strip-components=1
  else
    curl -fsSL --retry 3 -o "${work}/etcd.zip" "${base}/etcd-${ETCD_VERSION}-${os}-${arch}.zip"
    unzip -q "${work}/etcd.zip" -d "${work}/etcd"
    cp "${work}/etcd/etcd-${ETCD_VERSION}-${os}-${arch}/etcd" "${etcd_dir}/"
  fi
fi

./bin/kube-foundationdb --listen-address "127.0.0.1:${SHIM_PORT}" --metrics-bind-address 0 \
  --fdb-directory "bench-$$" > "${work}/shim.log" 2>&1 &
pids+=($!)
wait_for_port "${SHIM_PORT}" shim "${work}/shim.log"

"${etcd_dir}/etcd" --name bench --data-dir "${work}/etcd-data" \
  --listen-client-urls "http://127.0.0.1:${ETCD_PORT}" \
  --advertise-client-urls "http://127.0.0.1:${ETCD_PORT}" \
  --listen-peer-urls "http://127.0.0.1:${ETCD_PEER_PORT}" \
  --initial-advertise-peer-urls "http://127.0.0.1:${ETCD_PEER_PORT}" \
  --initial-cluster "bench=http://127.0.0.1:${ETCD_PEER_PORT}" > "${work}/etcd.log" 2>&1 &
pids+=($!)
wait_for_port "${ETCD_PORT}" etcd "${work}/etcd.log"

echo "## kube-foundationdb (FoundationDB)"
go run ./test/bench --endpoint "http://127.0.0.1:${SHIM_PORT}" --prefix "/registry/bench-$(date +%s)"
echo
echo "## etcd ${ETCD_VERSION}"
go run ./test/bench --endpoint "http://127.0.0.1:${ETCD_PORT}" --prefix "/registry/bench-$(date +%s)"

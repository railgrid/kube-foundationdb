#!/usr/bin/env bash
# End-to-end test of the image and the Helm chart: `make e2e-kind`.
#
# Creates a kind cluster, runs a single-process FoundationDB in it, builds the
# image, installs the chart with two replicas, and runs the etcd client smoke
# tests (test/smoke) through a port-forward to the chart's Service. Needs
# Docker, kind, kubectl, helm, curl and Go.
#
#   E2E_KEEP=1          keep the cluster afterwards (kind delete cluster --name kfdb-e2e)
#   KIND_NODE_IMAGE     node image, default kind's own
#   E2E_SKIP_BUILD=1    use an $IMAGE that is already built
#
# What the run leaves for debugging is in .e2e-kind/ (pod logs, descriptions).
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${root}"

IMAGE="${IMAGE:-kube-foundationdb:dev}"
FDB_VERSION="${FDB_VERSION:-7.3.77}"
CLUSTER="${E2E_KIND_CLUSTER:-kfdb-e2e}"
NAMESPACE=kube-foundationdb
LOCAL_PORT="${E2E_LOCAL_PORT:-23792}"
run_dir="${root}/.e2e-kind"
kubeconfig="${run_dir}/kubeconfig"
rm -rf "${run_dir}"
mkdir -p "${run_dir}"

k() { kubectl --kubeconfig "${kubeconfig}" "$@"; }

forward_pid=""
finish() {
  local rc=$?
  if [[ -n "${forward_pid}" ]]; then
    kill "${forward_pid}" 2>/dev/null || true
  fi
  if (( rc != 0 )) && [[ -s "${kubeconfig}" ]]; then
    echo "== failed; collecting pod state into ${run_dir}" >&2
    k get pods -A -o wide > "${run_dir}/pods.log" 2>&1 || true
    k -n "${NAMESPACE}" describe pods > "${run_dir}/describe-pods.log" 2>&1 || true
    k -n "${NAMESPACE}" get events --sort-by=.lastTimestamp > "${run_dir}/events.log" 2>&1 || true
    for pod in $(k -n "${NAMESPACE}" get pods -o name 2>/dev/null); do
      k -n "${NAMESPACE}" logs "${pod}" --all-containers --tail=2000 \
        > "${run_dir}/$(basename "${pod}").log" 2>&1 || true
    done
    tail -40 "${run_dir}"/kube-foundationdb-*.log >&2 2>/dev/null || true
  fi
  if [[ -z "${E2E_KEEP:-}" ]]; then
    kind delete cluster --name "${CLUSTER}" >/dev/null 2>&1 || true
  fi
  exit "${rc}"
}
trap finish EXIT

if [[ -z "${E2E_SKIP_BUILD:-}" ]]; then
  echo "== building ${IMAGE}"
  docker build --build-arg "FDB_VERSION=${FDB_VERSION}" -t "${IMAGE}" .
fi

echo "== creating kind cluster ${CLUSTER}"
kind delete cluster --name "${CLUSTER}" >/dev/null 2>&1 || true
kind create cluster --name "${CLUSTER}" --kubeconfig "${kubeconfig}" --wait 120s \
  ${KIND_NODE_IMAGE:+--image "${KIND_NODE_IMAGE}"}
kind load docker-image "${IMAGE}" --name "${CLUSTER}"

echo "== FoundationDB ${FDB_VERSION}"
k create namespace "${NAMESPACE}"
cluster_file="kube:fdb@fdb-0.fdb.${NAMESPACE}.svc.cluster.local:4500"
k -n "${NAMESPACE}" apply -f - <<YAML
apiVersion: v1
kind: Service
metadata:
  name: fdb
spec:
  clusterIP: None
  # The coordinator's name must resolve before the server is up: it reads it
  # from its own cluster file.
  publishNotReadyAddresses: true
  selector:
    app: fdb
  ports:
  - name: fdb
    port: 4500
---
apiVersion: apps/v1
kind: StatefulSet
metadata:
  name: fdb
spec:
  serviceName: fdb
  replicas: 1
  selector:
    matchLabels:
      app: fdb
  template:
    metadata:
      labels:
        app: fdb
    spec:
      containers:
      - name: fdb
        image: foundationdb/foundationdb:${FDB_VERSION}
        command:
        - bash
        - -c
        - |
          set -eu
          mkdir -p /var/fdb/data /var/fdb/logs
          echo "${cluster_file}" > /var/fdb/fdb.cluster
          exec fdbserver --listen-address 0.0.0.0:4500 --public-address "\${POD_IP}:4500" \
            --datadir /var/fdb/data --logdir /var/fdb/logs -C /var/fdb/fdb.cluster
        env:
        - name: POD_IP
          valueFrom:
            fieldRef:
              fieldPath: status.podIP
        ports:
        - containerPort: 4500
        volumeMounts:
        - name: data
          mountPath: /var/fdb
      volumes:
      - name: data
        emptyDir: {}
YAML
k -n "${NAMESPACE}" rollout status statefulset/fdb --timeout=300s
k -n "${NAMESPACE}" exec fdb-0 -- fdbcli -C /var/fdb/fdb.cluster --exec "configure new single ssd" --timeout 60
available=""
for _ in $(seq 1 60); do
  if k -n "${NAMESPACE}" exec fdb-0 -- fdbcli -C /var/fdb/fdb.cluster --exec "status minimal" --timeout 5 2>/dev/null | grep -q "available"; then
    available=yes
    break
  fi
  sleep 2
done
if [[ -z "${available}" ]]; then
  echo "FoundationDB did not become available:" >&2
  k -n "${NAMESPACE}" exec fdb-0 -- fdbcli -C /var/fdb/fdb.cluster --exec "status" --timeout 10 >&2 || true
  exit 1
fi

echo "== installing the chart"
repository="${IMAGE%:*}"
tag="${IMAGE##*:}"
helm --kubeconfig "${kubeconfig}" install kube-foundationdb deploy/chart \
  --namespace "${NAMESPACE}" \
  --set "image.repository=${repository}" --set "image.tag=${tag}" \
  --set "foundationdb.clusterFile.value=${cluster_file}" \
  --set foundationdb.directory=e2e-kind \
  --set replicas=2 \
  --wait --timeout 300s
k -n "${NAMESPACE}" rollout status deployment/kube-foundationdb --timeout=120s

ready="$(k -n "${NAMESPACE}" get deployment kube-foundationdb -o jsonpath='{.status.readyReplicas}')"
if [[ "${ready}" != 2 ]]; then
  echo "expected 2 ready replicas, got ${ready:-0}" >&2
  exit 1
fi
user="$(k -n "${NAMESPACE}" exec deployment/kube-foundationdb -c kube-foundationdb -- id -u)"
if [[ "${user}" != 65532 ]]; then
  echo "the shim runs as uid ${user}, expected 65532" >&2
  exit 1
fi

echo "== smoke tests through the Service"
k -n "${NAMESPACE}" port-forward service/kube-foundationdb "${LOCAL_PORT}:2379" > "${run_dir}/port-forward.log" 2>&1 &
forward_pid=$!
for _ in $(seq 1 30); do
  (exec 3<>"/dev/tcp/127.0.0.1/${LOCAL_PORT}") 2>/dev/null && break
  sleep 1
done
KUBE_FDB_ENDPOINT="http://127.0.0.1:${LOCAL_PORT}" go test ./test/smoke/ -v -count=1

echo "== metrics"
kill "${forward_pid}" 2>/dev/null || true
k -n "${NAMESPACE}" port-forward service/kube-foundationdb "${LOCAL_PORT}:8080" > "${run_dir}/port-forward-metrics.log" 2>&1 &
forward_pid=$!
metrics=""
for _ in $(seq 1 30); do
  if metrics="$(curl -fsS --max-time 5 "http://127.0.0.1:${LOCAL_PORT}/metrics" 2>/dev/null)"; then
    break
  fi
  sleep 1
done
if ! grep -q '^go_goroutines' <<<"${metrics}"; then
  echo "the metrics endpoint did not answer with Prometheus metrics" >&2
  exit 1
fi

echo "== e2e-kind passed"

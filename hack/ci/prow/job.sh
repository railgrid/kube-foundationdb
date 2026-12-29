#!/usr/bin/env bash
# Body of every Prow job: `hack/ci/prow/job.sh <job>`. The presubmits are in
# .prow.yaml; the periodics (conformance per Kubernetes minor, the benchmark)
# are in railgrid/ops, cicd/apps/railgrid-dev/prow/config.yaml.
#
# Each case is the Makefile target a developer runs locally; nothing is
# defined only here. Runs as the unprivileged `ci` user from the repo root
# (runner.sh of the railgrid/railgrid CI image).
set -euo pipefail

cd "$(git rev-parse --show-toplevel)"

job="${1:?usage: job.sh <job> [K8S_VERSION]}"
echo "== job=${job} go=$(go env GOVERSION) commit=$(git rev-parse --short HEAD)"
export ARTIFACTS="${ARTIFACTS:-/tmp/artifacts}"
mkdir -p "${ARTIFACTS}"

# On failure, keep the logs the suites leave in the checkout: FoundationDB's
# and the shims', the run directory of the kind suite (pod logs included), and
# kind's own logs. conformance.sh writes into $ARTIFACTS itself.
keep_logs_on_failure() {
  local rc=$?
  if (( rc != 0 )); then
    if [[ -d .fdb/logs ]]; then
      mkdir -p "${ARTIFACTS}/fdb"
      # FoundationDB's own traces are large; the newest is enough.
      find .fdb/logs -maxdepth 1 -type f \( -name '*.log' -o -name '*.out' \) -exec cp {} "${ARTIFACTS}/fdb/" \; || true
      newest="$(ls -t .fdb/logs/trace.*.xml 2>/dev/null | head -1 || true)"
      if [[ -n "${newest}" ]]; then
        tail -c 5000000 "${newest}" > "${ARTIFACTS}/fdb/trace-tail.xml" || true
      fi
    fi
    if [[ -d .e2e-kind ]]; then
      mkdir -p "${ARTIFACTS}/e2e-kind"
      find .e2e-kind -maxdepth 1 -name '*.log' -exec cp {} "${ARTIFACTS}/e2e-kind/" \; || true
    fi
    if command -v kind >/dev/null 2>&1 && docker info >/dev/null 2>&1; then
      for cluster in $(kind get clusters 2>/dev/null); do
        kind export logs "${ARTIFACTS}/kind-logs/${cluster}" --name "${cluster}" || true
      done
    fi
  fi
  exit "${rc}"
}
trap keep_logs_on_failure EXIT

docker_info() {
  docker info --format '== docker {{.ServerVersion}}, cgroup v{{.CgroupVersion}}, {{.Driver}}'
}

case "${job}" in
  verify)
    # vet compiles the cgo bindings, so the client library is needed; no server.
    make fdb-install
    make verify
    make build
    ;;

  # Two fdbserver processes and fewer 2 MiB records than a workstation run:
  # the pod's FoundationDB is small, and 300 such records back its commit
  # queue up past the transaction timeout.
  test)
    make fdb-install
    make fdb-start FDB_PROCESSES=2
    FDB_TEST_LARGE_RECORDS=100 make test
    RESULTS_DIR="${ARTIFACTS}/robustness" make test-robustness
    ;;

  e2e-kcp)
    make fdb-install
    make test-e2e-kcp
    ;;

  e2e-kind)
    docker_info
    # E2E_KEEP keeps the cluster for the log export above; the pod is thrown away.
    make e2e-kind E2E_KEEP=1
    ;;

  # Optional second argument: the Kubernetes version, as the periodics pass it.
  conformance)
    docker_info
    make fdb-install
    make conformance-all ${2:+K8S_VERSION="$2"}
    ;;

  # Informational, weekly: numbers on shared nodes are indicative only.
  bench)
    make fdb-install
    make bench-compare | tee "${ARTIFACTS}/bench.md"
    ;;

  *)
    echo "unknown job: ${job}" >&2
    exit 2
    ;;
esac

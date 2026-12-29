# Prow CI

Prow runs on the railgrid-dev cluster at https://prow-dev.railgrid.ai (log in
with GitHub; railgrid org members only). Its deployment and configuration live
in `railgrid/ops` (`cicd/apps/railgrid-dev/prow/`). This repository owns the
presubmit definitions and what every job runs. The only GitHub Actions
workflow is `publish.yaml`, which publishes the image and the chart after a
merge; it tests nothing.

| File | What |
| ---- | ---- |
| `/.prow.yaml` | The presubmits: name, trigger, image, resources. Read from the PR's own HEAD |
| `hack/ci/prow/job.sh` | What each job runs. One `case` per job, each a Makefile target |
| `/OWNERS` | Who can approve |
| `railgrid/ops`, `cicd/apps/railgrid-dev/prow/config.yaml` | The periodics (Prow cannot read those from a repository) |

| Job | When | Runs |
| --- | ---- | ---- |
| `pull-kube-foundationdb-verify` | every PR | `make verify`, `make build` |
| `pull-kube-foundationdb-test` | every PR | `make test`, `make test-robustness` |
| `pull-kube-foundationdb-e2e-kcp` | every PR | `make test-e2e-kcp`: kcp on the shim, latest three kcp minors |
| `pull-kube-foundationdb-e2e-kind` | every PR | `make e2e-kind`: image and chart in a kind cluster (Docker in the pod, privileged) |
| `pull-kube-foundationdb-conformance` | `/test pull-kube-foundationdb-conformance` | `make conformance-all`: sig-api-machinery conformance, newest Kubernetes minor (privileged) |
| `periodic-kube-foundationdb-conformance-<minor>` | nightly | the same, one job per Kubernetes minor |
| `periodic-kube-foundationdb-bench` | weekly | `make bench-compare`: the shim next to etcd; the table is the job's `bench.md` artifact |

Jobs that need FoundationDB install it into `.fdb/` of the checkout with
`make fdb-install` (no root) and run one `fdbserver` in the job pod.

The image is `ghcr.io/railgrid/railgrid-ci`, built by railgrid/railgrid
(`hack/ci/prow/image/` there). Its Go must be at least the `go` line of
`go.mod`; a newer `go` line still works (the toolchain is downloaded), only
slower. To move to a new image version, change the tag in `.prow.yaml` and in
the periodics in railgrid/ops.

The repository is public: job pods clone it anonymously and need no key.

## Versions under test

| What | Where to change it |
| ---- | ------------------ |
| kcp releases of `e2e-kcp` | `KCP_VERSIONS` in the `Makefile` |
| Kubernetes version of the on-demand conformance job | `K8S_VERSION` in the `Makefile` |
| Kubernetes versions of the nightly conformance jobs | the periodics' arguments in railgrid/ops (keep `K8S_VERSIONS` in the `Makefile` the same) |
| FoundationDB | `FDB_VERSION` in the `Makefile`, `hack/install-fdb.sh` and the `Dockerfile` |

## Working with it

| Comment on a PR | Effect |
| --------------- | ------ |
| `/test all` or `/test pull-kube-foundationdb-verify` | Run all default jobs, or one |
| `/test pull-kube-foundationdb-conformance` | Run the on-demand conformance job |
| `/retest` | Re-run failed jobs |
| `/ok-to-test` | Org member: allow tests on a PR from outside the org |
| `/approve`, `/approve cancel` | Approver from `OWNERS`: add or remove `approved` |
| `/hold`, `/hold cancel` | Stop or resume merging |
| `/override pull-kube-foundationdb-<job>` | Approver: waive a job on this PR |

Tide merges a PR when it has `approved`, no `do-not-merge/*` label, and every
status on it is green. `approved` takes an explicit `/approve`, on an
approver's own PR too.

**`/ok-to-test` is a security decision.** This repository is public, and the
kind and conformance jobs run privileged on the same nodes as the dev
platform. Before allowing an outside PR, read its diff, including `.prow.yaml`
and everything under `hack/`.

## Running a job locally

```bash
docker run --rm -v "$PWD:/src:ro" ghcr.io/railgrid/railgrid-ci:v3 bash -c \
  'git clone -q /src /work && cd /work && runner.sh hack/ci/prow/job.sh verify'
# e2e-kind, conformance: add --privileged -e DOCKER_IN_DOCKER_ENABLED=true -v /var/lib/docker
```

Uncommitted changes are not in the clone; commit first. Without the image, the
Makefile targets in the table above are the same thing.

## Setting Prow up for this repository (once)

1. In railgrid/ops, `cicd/apps/railgrid-dev/prow/`: the repository is listed
   in `config.yaml` (`in_repo_config`, `tide.merge_method`, `tide.queries`)
   and in `plugins.yaml` (`plugins`, `triggers`, `approve`), and the periodics
   are at the bottom of `config.yaml`.
2. Install the `railgrid-prow` GitHub App on this repository.
3. Add the App as a bypass actor on the ruleset that protects `main`, or
   GitHub rejects Tide's merges.

# kube-foundationdb

An etcd shim backed by [FoundationDB](https://www.foundationdb.org/), letting
Kubernetes-style API servers — including [kcp](https://kcp.io) — use a
FoundationDB cluster as their storage backend instead of etcd.

```
kcp / kube-apiserver ── etcd v3 gRPC ──> kube-foundationdb ── libfdb_c ──> FoundationDB
```

The shim is [kine](https://github.com/k3s-io/kine) with a FoundationDB driver.
The driver (`pkg/drivers/fdb`) is derived from the Apache-2.0
[f8n](https://github.com/melgenek/f8n) project (see `NOTICE`): etcd revisions
map to FDB versionstamps (one transaction per commit batch makes the 8-byte
commit version a unique, monotonic int64), full revision history is materialized
in FDB subspaces (`by-revision`, `by-key-and-revision`, watch log, compaction
watermark), values are split across keys to stay under FDB's 100 KB value
limit, and watches stream from the revision log. Background loops handle TTL
(leases) and compaction. See `FEASIBILITY.md` for the design research.

## Versions

| Dependency | Version | Notes |
|---|---|---|
| kine | v0.18.0 | the etcd API front end; the driver implements its `server.Backend` |
| etcd API and client | v3.7 | |
| Kubernetes libraries | v0.38 | used by the tests only; the shim itself needs none |
| FoundationDB | 7.3 | client and cluster must have the same major.minor |
| Go | 1.27 | cgo is required |

Tested against kcp v0.34, v0.33 and v0.32 (`make test-e2e-kcp`) and against
Kubernetes v1.37, v1.36 and v1.35 through k3s (`make conformance-all`).

## Layout

- `cmd/kube-foundationdb`: the shim binary (kine app + FDB driver)
- `cmd/etcd-migrate`, `pkg/migrate`: copies an etcd into the shim
- `pkg/drivers/fdb`: the FoundationDB kine driver
- `deploy/chart`: the Helm chart ([reference](deploy/chart/README.md))
- `test/smoke`: etcd clientv3 round-trip tests against a running shim
- `test/e2e`: boots the shim and a real `kcp` binary on top of it
- `test/robustness`: the etcd robustness harness (its own Go module)
- `test/bench`: apiserver-shaped benchmark for any etcd-compatible endpoint
- `hack/`: scripts behind the Makefile targets; `hack/ci/prow` is the CI
- `.fdb/` (gitignored): local FoundationDB install, cluster file and data

## Local FoundationDB

```sh
make fdb-install   # FoundationDB 7.3 into .fdb/, no root (Linux and macOS)
make fdb-start     # one fdbserver on 127.0.0.1:4500 (idempotent)
make fdb-stop
```

`hack/install-fdb.sh` downloads the official packages from
[apple/foundationdb releases](https://github.com/apple/foundationdb/releases),
checks them against the published checksums and unpacks them in place: the
client library, the headers, `fdbserver` and `fdbcli`. The Makefile points cgo
at `.fdb/`, so every `make` target builds against it.

FoundationDB stops accepting writes when the disk holding its data has less
than 5% free space. If the tests time out with FDB error 1031, check the disk.

## Usage

```sh
make build         # bin/kube-foundationdb
make run           # shim on 127.0.0.1:2379

# elsewhere:
kcp start --etcd-servers http://127.0.0.1:2379
# or
kube-apiserver --etcd-servers http://127.0.0.1:2379 ...
```

The shim finds the cluster through the cluster file (`FDB_CLUSTER_FILE`, or
`/etc/foundationdb/fdb.cluster`), or through `--endpoint fdb://<cluster string>`.
`--fdb-directory` names the FoundationDB directory the data lives in: control
planes with different directories share one cluster without seeing each
other. Any number of shims can serve the same directory.

The etcd API is plaintext and unauthenticated unless `--server-cert-file`,
`--server-key-file` and, for client certificates, `--trusted-ca-file` are
given. `--ca-file`, `--cert-file` and `--key-file` are the TLS settings of the
connection to FoundationDB.

### Revisions

A revision is the FoundationDB commit version of a write. The revision a read
or a watch reports is that of the newest write in the directory, as with etcd:
it does not advance while nothing is written. (Before the move to kine v0.18
the shim reported FoundationDB's read version, which advances with time.
Clients that kept such a revision across an upgrade may get "future revision"
errors until the next write; API servers recover by relisting.)

## Deploying

The image is `ghcr.io/railgrid/kube-foundationdb`, the chart
`oci://ghcr.io/railgrid/charts/kube-foundationdb`:

```sh
helm install kube-foundationdb oci://ghcr.io/railgrid/charts/kube-foundationdb \
  --version <version> --namespace kube-foundationdb --create-namespace \
  --set foundationdb.clusterFile.configMap.name=<cluster>-config
```

The chart does not install FoundationDB. See
[deploy/chart/README.md](deploy/chart/README.md) for the values, TLS and how
to point an API server at the Service.

To move an existing control plane from etcd, and to run several kcp shards on
one FoundationDB cluster, see [docs/migration.md](docs/migration.md).

`make image` builds the image locally. FoundationDB servers advertise their
registered addresses, so the cluster must be reachable at those addresses
from inside the container, not through port mapping.

### Releases

`.github/workflows/publish.yaml` publishes after every merge to main (image
`:sha-<commit>` and `:main`, chart `0.0.0-main`) and on a `vX.Y.Z` tag (image
`:vX.Y.Z`, chart `X.Y.Z`, and a GitHub release). To release, tag a commit of
main and push the tag.

## Tests

```sh
make verify           # gofmt, vet, go.mod tidiness, chart lint (no database)
make test-driver      # driver suite against a real FoundationDB
make test-smoke       # etcd clientv3 put/get/txn/list/watch against a shim it starts
make test-robustness  # etcd robustness harness: linearizability and watch validation
make test-e2e-kcp     # kcp on the shim, for each release in KCP_VERSIONS
make test-e2e         # the same against your own kcp build (KCP_BINARY)
make e2e-kind         # image + chart + FoundationDB in a kind cluster
make conformance-all  # upstream sig-api-machinery conformance on k3s (K8S_VERSION)
```

`test/e2e` also migrates: kcp is filled on a real etcd, the etcd is copied
into the shim, and the same kcp is started on it.

`test/e2e` starts the shim on a random port with a per-run directory, starts
`kcp start --etcd-servers ...` on it, and checks CRUD, watch delivery and that
a Workspace becomes `Ready`. It also covers **HA** (kcp against two shim
replicas: cross-shim watch delivery bounded by `--fdb-poll-interval`, and
failover when a shim is killed) and **multi-tenancy** (two isolated kcp
control planes on one FoundationDB cluster via separate `--fdb-directory`).

`test/robustness` runs the etcd robustness framework (Kubernetes-shaped
traffic, porcupine linearizability validation, watch validation) against the
in-process driver. The harness is adapted from f8n and follows etcd v3.7. It
uses sequential test revisions (`UseSequentialId`), as the etcd model requires
gapless revisions.

`make conformance-all` runs k3s in Docker with the shim as its datastore and
then the official conformance image (sig-api-machinery focus), the same
harness the f8n project uses. The skip list is f8n's (features orthogonal to
storage). The API server runs with `etcd-compaction-interval=10s` to stress
the shim's compaction path. `conformance-shim`, `conformance-k3s` and
`conformance` are the same steps by hand.

## CI

Pull requests are tested by Prow at https://prow-dev.railgrid.ai; the jobs are
in `.prow.yaml` and each runs one of the Makefile targets above. Nightly
conformance for the latest three Kubernetes minors and a weekly benchmark are
Prow periodics. See [hack/ci/prow/README.md](hack/ci/prow/README.md).

## Benchmarks

`test/bench` measures apiserver-shaped workloads (guarded-txn create/update,
point gets, prefix lists, watch delivery latency) against any etcd-compatible
endpoint — the general-purpose etcd benchmark tool can't be used because kine
shims only serve the apiserver's API subset. Run `make bench` against a running
shim, or `make bench-compare` for the shim next to a real etcd.

Indicative numbers, measured before the move to kine v0.18 (M-series MacBook, single-node FDB 7.3.77 ssd engine vs
etcd v3.6.4, 20 workers, 1.5 KB values):

| Workload | kube-foundationdb | etcd v3.6.4 |
|---|---|---|
| create (guarded txn) | 2677 ops/s, p50 7.1 ms | 2401 ops/s, p50 7.3 ms |
| get+update (guarded txn) | 2771 ops/s, p50 6.9 ms | 1332 ops/s, p50 13.9 ms |
| point get | 16.2k ops/s, p50 1.1 ms | 55.7k ops/s, p50 0.3 ms |
| list 2000 objects | p50 22–39 ms (compaction-recency dependent) | p50 6–9 ms |
| watch delivery | p50 1.0 ms | p50 <10 µs |

Writes are competitive; reads pay one FDB network round-trip. Unpaginated
LISTs went from 372 ms to 25.5 ms (14.6×) via read pipelining plus a
current-value subspace that lets a list scan exactly the live bytes of a
prefix in one contiguous range read (lazy migration: pre-existing records
fall back to point reads until rewritten). CPU profiling showed proto/gRPC
marshaling at ~2 % of the budget — the wins were bytes-scanned and
allocations, not serialization. See
[docs/performance.md](docs/performance.md) for the full analysis.

## Status / limitations

- Single kine limitation applies: no general-purpose etcd API (only the subset
  API servers use); auth/member APIs are not served.
- The etcd API is unauthenticated unless TLS with a client CA is configured.
- FDB constraints: records ≤ ~2 MiB (chunked), transactions bounded by FDB's
  5 s / 10 MB limits (paginated internally).
- The Go bindings require cgo and a `libfdb_c` matching the cluster's
  major.minor version (7.3 here).

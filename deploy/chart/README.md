# kube-foundationdb Helm chart

Installs the kube-foundationdb shim: a Deployment that serves the etcd v3 API
on port 2379 and stores the data in a FoundationDB cluster, and a Service in
front of it. Point `kube-apiserver` or `kcp` at the Service with
`--etcd-servers`.

The chart does not install FoundationDB. Run it with the
[FoundationDB operator](https://github.com/FoundationDB/fdb-kubernetes-operator)
or outside the cluster, and give the chart its cluster file. The image's
client library is 7.3, so the cluster must be 7.3.x.

## Install

```sh
helm install kube-foundationdb oci://ghcr.io/railgrid/charts/kube-foundationdb \
  --version <version> --namespace kube-foundationdb --create-namespace \
  --set foundationdb.clusterFile.configMap.name=my-cluster-config
```

Released versions are `X.Y.Z`. `0.0.0-main` is the latest build of the main
branch and is overwritten by every merge.

Then, for the API server:

```
--etcd-servers=http://kube-foundationdb.kube-foundationdb.svc:2379
```

## The cluster file

Exactly one of these is required; the chart refuses to render otherwise.

| Value | Use |
| ----- | --- |
| `foundationdb.clusterFile.configMap.name` (`.key`, default `cluster-file`) | An existing ConfigMap. The FoundationDB operator writes `<cluster name>-config` with the key `cluster-file` |
| `foundationdb.clusterFile.secret.name` (`.key`) | An existing Secret |
| `foundationdb.clusterFile.value` | The content itself, `<description>:<id>@<host>:<port>,...` |

The pods must be able to reach every FoundationDB process at the address it
advertises, not only the coordinators in the cluster file.

An init container copies the file into a writable volume, because the
FoundationDB client rewrites its cluster file when the coordinators change. A
pod started later reads the source again, so keep the source current when
coordinators move (the operator does this for its ConfigMap). A change to an
existing ConfigMap or Secret does not restart the pods; a change to
`foundationdb.clusterFile.value` does.

## Several control planes, several replicas

`foundationdb.directory` (default `etcd`) is the FoundationDB directory the
data lives in. Install one release per control plane, each with its own
directory, to share one FoundationDB cluster between them: they do not see
each other's keys. Changing the directory of a running release points the API
server at an empty store.

For kcp, that is one release per shard. `docs/migration.md` in the repository
describes that layout and how to move a shard from etcd.

The shim keeps no state, so every replica serves, and `replicas` can be
changed freely. A write made through one replica reaches watchers on another
within `foundationdb.pollInterval` (default 5ms).

## TLS

Without `tls.secretName` the etcd API is plaintext and unauthenticated:
whoever can reach the Service can read and write every key of the control
plane, Secrets included. Either turn TLS on with a client CA, or limit access
with `networkPolicy` or a mesh.

| Value | Effect |
| ----- | ------ |
| `tls.secretName` | A `kubernetes.io/tls` Secret; the etcd API is served with it. API server: `--etcd-cafile` |
| `tls.clientCA.secretName` (`.key`, default `ca.crt`) | Client certificates signed by this CA are required. API server: `--etcd-certfile`, `--etcd-keyfile` |
| `foundationdb.tls.secretName` (`.caKey`, `.certKey`, `.keyKey`) | Client certificate, key and CA for a FoundationDB cluster that requires TLS |
| `networkPolicy.enabled`, `networkPolicy.from` | Admit the etcd port only from these NetworkPolicy peers |

With TLS on, the readiness probe only checks that the port accepts
connections: the kubelet's gRPC probe cannot speak TLS.

## Metrics

Prometheus metrics are served on port 8080 at `/metrics` (`metrics.enabled`).
With TLS on they stay on plain HTTP unless `metrics.plainHTTP` is false.
`metrics.serviceMonitor.enabled` creates a ServiceMonitor for the Prometheus
operator.

## Other values

| Value | Default | |
| ----- | ------- | - |
| `replicas` | `2` | |
| `image.repository`, `image.tag`, `image.digest` | `ghcr.io/railgrid/kube-foundationdb`, the chart's appVersion | `digest` wins over `tag` |
| `logFormat`, `debug` | `plain`, `false` | |
| `extraArgs`, `extraEnv` | `[]` | Appended to the container. `kube-foundationdb --help` lists the flags, compaction settings among them |
| `service.type`, `service.port` | `ClusterIP`, `2379` | |
| `podDisruptionBudget.enabled`, `.maxUnavailable` | `true`, `1` | Only created when `replicas` is above 1 |
| `resources` | 250m / 256Mi requested, 2Gi memory limit | Size for your object count: large LISTs are held in memory |
| `strategy`, `probes`, `terminationGracePeriodSeconds` | see `values.yaml` | |
| `serviceAccount.*`, `imagePullSecrets`, `podAnnotations`, `podLabels`, `nodeSelector`, `tolerations`, `affinity`, `topologySpreadConstraints`, `priorityClassName`, `hostAliases` | | The usual |

The pod runs as user 65532 with a read-only root filesystem, no capabilities
and no ServiceAccount token.

## Developing the chart

`make chart-lint` lints the chart and renders it with each file in `ci/`.
`make e2e-kind` builds the image, installs the chart next to a single-process
FoundationDB in a kind cluster, and runs the etcd client smoke tests through
the Service.

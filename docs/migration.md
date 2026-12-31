# Moving a control plane from etcd to FoundationDB

This is for a `kube-apiserver` or a kcp shard that runs on etcd today and is
to run on kube-foundationdb. The copy is done by `etcd-migrate`, which is in
the container image and is built by `make build` (`bin/etcd-migrate`).

## Many kcp shards on one FoundationDB cluster

Each shard keeps a store of its own, as it has with a dedicated etcd. On
FoundationDB a store is a *directory*:

```
shard root  ──> shim (--fdb-directory kcp-root)  ──┐
shard alpha ──> shim (--fdb-directory kcp-alpha) ──┼──> one FoundationDB cluster
shard beta  ──> shim (--fdb-directory kcp-beta)  ──┘
```

- One shim Deployment per shard (one Helm release each, with its own
  `foundationdb.directory`), and that shard's `--etcd-servers` pointing at its
  Service. A shim process serves exactly one directory.
- Anything else of kcp's that has an etcd of its own, such as a separately
  run cache server, is one more store: give it a directory and a shim too.
- Shards do not see each other's keys, and each has its own revisions: a
  write in one shard does not move another shard's resource versions or wake
  its watches. `test/e2e` runs two kcp control planes on one cluster this way.
- Do not point two shards at the same directory, and do not separate shards
  by `--etcd-prefix` inside one directory: they would share one revision log,
  and every shard would read every other shard's events.

What changes compared with an etcd per shard:

- **One failure domain.** If the FoundationDB cluster is unavailable, every
  shard is. Size and spread it for that.
- **Shared capacity.** FoundationDB throttles the whole cluster when it falls
  behind; there is no quota per directory. A shard that writes heavily slows
  the others.
- **Backups are of the cluster.** `fdbbackup` takes all shards together.
  Restoring a single shard means restoring the key range of its directory.
- **Free space.** FoundationDB stops accepting writes when a storage process
  has less than 5% of its disk free, and that stops all shards.

## Migrating one store

Do this per shard. Shards can be moved one at a time: a shard on
FoundationDB and a shard on etcd work together as before, since each only
talks to its own store.

1. **Rehearse.** With the shard running, copy into a scratch directory to
   learn how long it takes and whether anything is refused:

   ```sh
   etcd-migrate --source-endpoints https://etcd:2379 \
     --source-cacert ca.crt --source-cert client.crt --source-key client.key \
     --dry-run
   ```

   `--dry-run` only reads: it prints the number of keys, their size and the
   largest value. A full rehearsal against a scratch shim (one started with a
   throwaway `--fdb-directory`) needs `--allow-live`, since the shard is
   writing.

2. **Install the shim** for this shard with an empty directory.

3. **Stop every API server of the shard.** Nothing may write to the etcd.

4. **Copy.**

   ```sh
   etcd-migrate \
     --source-endpoints https://etcd:2379 \
     --source-cacert ca.crt --source-cert client.crt --source-key client.key \
     --target-endpoints http://kube-foundationdb.kcp-alpha.svc:2379
   ```

   In the cluster, the same from the image:

   ```sh
   kubectl run etcd-migrate --rm -i --restart=Never \
     --image ghcr.io/railgrid/kube-foundationdb:<version> --command -- \
     etcd-migrate --source-endpoints ... --target-endpoints ...
   ```

   The copy reads the etcd at one revision, writes every key into the shim,
   then reads both sides again and compares them byte for byte. It exits
   non-zero if they differ, or if the etcd was written to while it ran. It
   only adds what the target does not have, so after an interruption run it
   again. Last, it compacts the shim's store at its newest revision, so that
   the copy itself is not replayed to clients as history.

5. **Start the shard** with `--etcd-servers` pointing at the shim. Leave
   everything else as it was: certificates, service account keys and the
   encryption configuration stay valid, because values are copied unchanged.

6. **Keep the etcd**, untouched, until you are sure. Going back is pointing
   `--etcd-servers` at it again, and loses what was written after step 5.

## What is and is not carried over

| | |
| --- | --- |
| Keys and values | Copied byte for byte, encrypted values included |
| Revisions | Not kept. Every object gets a new `resourceVersion`, a FoundationDB commit version, which may be smaller or larger than the etcd's. A client that comes back with a resource version from the etcd is told it is too old or too large, and lists again; informers do that by themselves |
| Keys with a TTL | Left out by default: Kubernetes Events, and the leases API servers hold on themselves, which they write again. `--leases keep` copies them with the time they have left |
| History | Not kept: only the current value of each key |
| etcd users, roles, members | Not applicable: the shim serves the key-value API only |

Values larger than about 2 MiB are refused by the shim; API servers do not
write such objects under their default limits.

## Tested

`test/e2e/migrate_test.go` (`make test-e2e-kcp`) runs kcp on a real etcd,
creates a workspace and a few hundred objects in it, copies the etcd, starts
the same kcp on the shim, and checks that everything is there, that migrated
objects can be updated and deleted, and that a new workspace becomes ready.
It has not been run against a production-sized store.

# kube-foundationdb: etcd shim backed by FoundationDB.
# The FDB Go bindings need cgo and libfdb_c at build and at run time. The
# client library's major.minor must match the FDB cluster (7.3 here).

ARG FDB_VERSION=7.3.77

FROM golang:1.27-bookworm AS builder
ARG FDB_VERSION
ARG TARGETARCH
# The package is checked against the .sha256 published next to it.
RUN set -eux; \
    case "$TARGETARCH" in \
      amd64) FDB_ARCH=amd64 ;; \
      arm64) FDB_ARCH=aarch64 ;; \
      *) echo "unsupported arch $TARGETARCH" >&2; exit 1 ;; \
    esac; \
    deb="foundationdb-clients_${FDB_VERSION}-1_${FDB_ARCH}.deb"; \
    base="https://github.com/apple/foundationdb/releases/download/${FDB_VERSION}"; \
    curl -fsSL --retry 3 -o "/tmp/${deb}" "${base}/${deb}"; \
    curl -fsSL --retry 3 -o "/tmp/${deb}.sha256" "${base}/${deb}.sha256"; \
    echo "$(awk '{print $1}' "/tmp/${deb}.sha256")  /tmp/${deb}" | sha256sum -c -; \
    dpkg -i "/tmp/${deb}"; \
    rm "/tmp/${deb}" "/tmp/${deb}.sha256"

WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd cmd
COPY pkg pkg
RUN CGO_ENABLED=1 go build -trimpath -o /out/kube-foundationdb ./cmd/kube-foundationdb \
    && CGO_ENABLED=0 go build -trimpath -o /out/etcd-migrate ./cmd/etcd-migrate

FROM debian:bookworm-slim
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/*
COPY --from=builder /usr/lib/libfdb_c.so /usr/lib/libfdb_c.so
COPY --from=builder /out/kube-foundationdb /usr/local/bin/kube-foundationdb
# Copies an etcd into the shim (docs/migration.md); not used by the shim.
COPY --from=builder /out/etcd-migrate /usr/local/bin/etcd-migrate

# The FDB client reads the cluster file named by FDB_CLUSTER_FILE (default
# /etc/foundationdb/fdb.cluster) and rewrites it when the coordinators change,
# so the file must be writable by this user. The Helm chart (deploy/chart)
# takes care of that.
USER 65532:65532
EXPOSE 2379 8080
ENTRYPOINT ["/usr/local/bin/kube-foundationdb"]
CMD ["--listen-address", "0.0.0.0:2379"]

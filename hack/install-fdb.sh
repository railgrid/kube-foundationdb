#!/usr/bin/env bash
# Installs FoundationDB into .fdb/ of the checkout, without root: the client
# library and headers the Go bindings compile against, and fdbserver/fdbcli
# for the tests. `make fdb-install` runs it; CI and laptops use the same thing.
#
#   .fdb/bin/{fdbserver,fdbcli}
#   .fdb/lib/libfdb_c.{so,dylib}
#   .fdb/include/foundationdb/*.h
#   .fdb/fdb.cluster                kube:fdb@127.0.0.1:4500
#
# The official release packages are downloaded from github.com/apple/foundationdb,
# checked against the .sha256 published next to them, and unpacked in place
# (the .deb packages on Linux, pkgutil --expand-full on macOS); nothing is installed
# into the system. The client library's major.minor must match the cluster's.
set -euo pipefail

FDB_VERSION="${FDB_VERSION:-7.3.77}"
FDB_DIR="${FDB_DIR:-$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)/.fdb}"
base="https://github.com/apple/foundationdb/releases/download/${FDB_VERSION}"

if [[ -f "${FDB_DIR}/.version" && "$(cat "${FDB_DIR}/.version")" == "${FDB_VERSION}" ]]; then
  echo "FoundationDB ${FDB_VERSION} is already in ${FDB_DIR}"
  exit 0
fi

tmp="$(mktemp -d)"
trap 'rm -rf "${tmp}"' EXIT

fetch() {
  local name="$1"
  curl -fsSL --retry 3 -o "${tmp}/${name}" "${base}/${name}"
  curl -fsSL --retry 3 -o "${tmp}/${name}.sha256" "${base}/${name}.sha256"
  local want got
  want="$(awk '{print $1}' "${tmp}/${name}.sha256")"
  if command -v sha256sum >/dev/null 2>&1; then
    got="$(sha256sum "${tmp}/${name}" | awk '{print $1}')"
  else
    got="$(shasum -a 256 "${tmp}/${name}" | awk '{print $1}')"
  fi
  if [[ -z "${want}" || "${want}" != "${got}" ]]; then
    echo "checksum mismatch for ${name}: want ${want}, got ${got}" >&2
    exit 1
  fi
}

# dpkg-deb where there is one; a .deb is an ar archive around data.tar.*
unpack_deb() {
  if command -v dpkg-deb >/dev/null 2>&1; then
    dpkg-deb -x "$1" "$2"
  else
    (cd "$2" && ar x "$1" && tar -xf data.tar.*)
  fi
}

mkdir -p "${FDB_DIR}/bin" "${FDB_DIR}/lib" "${FDB_DIR}/include/foundationdb"

case "$(uname -s)" in
  Linux)
    case "$(uname -m)" in
      x86_64) arch=amd64 ;;
      aarch64 | arm64) arch=aarch64 ;;
      *) echo "unsupported architecture $(uname -m)" >&2; exit 1 ;;
    esac
    for pkg in clients server; do
      deb="foundationdb-${pkg}_${FDB_VERSION}-1_${arch}.deb"
      fetch "${deb}"
      mkdir -p "${tmp}/${pkg}"
      unpack_deb "${tmp}/${deb}" "${tmp}/${pkg}"
    done
    cp "${tmp}/clients/usr/lib/libfdb_c.so" "${FDB_DIR}/lib/"
    cp "${tmp}/clients/usr/include/foundationdb/"*.h "${FDB_DIR}/include/foundationdb/"
    cp "${tmp}/clients/usr/bin/fdbcli" "${FDB_DIR}/bin/"
    cp "${tmp}/server/usr/sbin/fdbserver" "${FDB_DIR}/bin/"
    ;;
  Darwin)
    case "$(uname -m)" in
      arm64) arch=arm64 ;;
      x86_64) arch=x86_64 ;;
      *) echo "unsupported architecture $(uname -m)" >&2; exit 1 ;;
    esac
    pkg="FoundationDB-${FDB_VERSION}_${arch}.pkg"
    fetch "${pkg}"
    pkgutil --expand-full "${tmp}/${pkg}" "${tmp}/expanded"
    clients="${tmp}/expanded/FoundationDB-clients.pkg/Payload/usr/local"
    server="${tmp}/expanded/FoundationDB-server.pkg/Payload/usr/local"
    cp "${clients}/lib/libfdb_c.dylib" "${FDB_DIR}/lib/"
    cp "${clients}/include/foundationdb/"*.h "${FDB_DIR}/include/foundationdb/"
    cp "${clients}/bin/fdbcli" "${FDB_DIR}/bin/"
    cp "${server}/libexec/fdbserver" "${FDB_DIR}/bin/"
    ;;
  *)
    echo "unsupported OS $(uname -s)" >&2
    exit 1
    ;;
esac

if [[ ! -f "${FDB_DIR}/fdb.cluster" ]]; then
  echo "kube:fdb@127.0.0.1:4500" > "${FDB_DIR}/fdb.cluster"
fi
echo "${FDB_VERSION}" > "${FDB_DIR}/.version"
echo "FoundationDB ${FDB_VERSION} installed in ${FDB_DIR}"

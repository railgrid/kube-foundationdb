#!/usr/bin/env bash
# Downloads an etcd release into .etcd/<version>/ of the checkout and prints
# the path of its etcd binary. The migration e2e and `make bench-compare` run
# a real etcd with it.
set -euo pipefail

version="${1:-${ETCD_VERSION:-v3.7.5}}"
root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
dir="${root}/.etcd/${version}"

if [[ ! -x "${dir}/etcd" ]]; then
  os="$(uname -s | tr '[:upper:]' '[:lower:]')"
  case "$(uname -m)" in
    x86_64) arch=amd64 ;;
    aarch64 | arm64) arch=arm64 ;;
    *) echo "unsupported architecture $(uname -m)" >&2; exit 1 ;;
  esac
  base="https://github.com/etcd-io/etcd/releases/download/${version}"
  name="etcd-${version}-${os}-${arch}"
  work="$(mktemp -d)"
  mkdir -p "${dir}"
  curl -fsSL --retry 3 -o "${work}/SHA256SUMS" "${base}/SHA256SUMS"
  if [[ "${os}" == linux ]]; then
    archive="${name}.tar.gz"
  else
    archive="${name}.zip"
  fi
  curl -fsSL --retry 3 -o "${work}/${archive}" "${base}/${archive}"
  want="$(awk -v f="${archive}" '$2 == f {print $1}' "${work}/SHA256SUMS")"
  if command -v sha256sum >/dev/null 2>&1; then
    got="$(sha256sum "${work}/${archive}" | awk '{print $1}')"
  else
    got="$(shasum -a 256 "${work}/${archive}" | awk '{print $1}')"
  fi
  if [[ -z "${want}" || "${want}" != "${got}" ]]; then
    echo "checksum mismatch for ${archive}: want ${want:-<none published>}, got ${got}" >&2
    exit 1
  fi
  if [[ "${os}" == linux ]]; then
    tar -xzf "${work}/${archive}" -C "${work}"
  else
    unzip -q "${work}/${archive}" -d "${work}"
  fi
  cp "${work}/${name}/etcd" "${dir}/etcd"
fi

echo "${dir}/etcd"

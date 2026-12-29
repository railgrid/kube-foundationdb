#!/usr/bin/env bash
# Downloads a kcp release into .kcp/<version>/ of the checkout and prints the
# path of its kcp binary. `make test-e2e-kcp` runs the e2e suite against each
# supported kcp release with it.
set -euo pipefail

version="${1:?usage: download-kcp.sh <version, e.g. v0.34.1>}"
root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
dir="${root}/.kcp/${version}"

if [[ ! -x "${dir}/bin/kcp" ]]; then
  os="$(uname -s | tr '[:upper:]' '[:lower:]')"
  case "$(uname -m)" in
    x86_64) arch=amd64 ;;
    aarch64 | arm64) arch=arm64 ;;
    *) echo "unsupported architecture $(uname -m)" >&2; exit 1 ;;
  esac
  tmp="$(mktemp -d)"
  trap 'rm -rf "${tmp}"' EXIT
  base="https://github.com/kcp-dev/kcp/releases/download/${version}"
  tarball="kcp_${version#v}_${os}_${arch}.tar.gz"
  curl -fsSL --retry 3 -o "${tmp}/${tarball}" "${base}/${tarball}"
  curl -fsSL --retry 3 -o "${tmp}/checksums.txt" "${base}/kcp_${version#v}_checksums.txt"
  want="$(awk -v f="${tarball}" '$2 == f {print $1}' "${tmp}/checksums.txt")"
  if command -v sha256sum >/dev/null 2>&1; then
    got="$(sha256sum "${tmp}/${tarball}" | awk '{print $1}')"
  else
    got="$(shasum -a 256 "${tmp}/${tarball}" | awk '{print $1}')"
  fi
  if [[ -z "${want}" || "${want}" != "${got}" ]]; then
    echo "checksum mismatch for ${tarball}: want ${want}, got ${got}" >&2
    exit 1
  fi
  mkdir -p "${dir}"
  tar -xzf "${tmp}/${tarball}" -C "${dir}"
fi
echo "${dir}/bin/kcp"

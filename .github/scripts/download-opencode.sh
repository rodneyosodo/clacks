#!/usr/bin/env bash
# Download a specific opencode release binary (linux x64) for compat tests.
#
# Usage: download-opencode.sh <version e.g. v2.4.6> <dest-dir>
#
# The tarball SHA256 for every matrix version is pinned in this script
# (EXPECTED_SHA below), recorded when the version was added to the matrix.
# Verification is fail-closed:
#   * the downloaded (or cache-restored) tarball must match the pinned
#     hash — a compromised release origin cannot pass by also serving a
#     matching checksum file, because the pin lives in this repo;
#   * when the release publishes SHA256SUMS it must list our tarball and
#     agree with the pin (a fetch error other than 404 is fatal; only a
#     genuine 404 — releases before ~v2.2 publish none — falls back to
#     the pin alone).
# Adding a version to the matrix means adding its pin here first.
# Extracts the `opencode` binary into <dest-dir>/opencode-<version>/opencode.
set -euo pipefail

VERSION="${1:?usage: download-opencode.sh <version> <dest-dir>}"
DEST="${2:?usage: download-opencode.sh <version> <dest-dir>}"
BASE="https://github.com/anomalyco/opencode/releases/download/${VERSION}"
WORK="${DEST}/opencode-${VERSION}"
TAR="${WORK}/opencode-linux-x64.tar.gz"

case "${VERSION}" in
  v1.18.35) EXPECTED_SHA256="c8f888b451f5494a18f858fffb0e0b68f4e4baa9c241761c5f206884f0fa640d" ;;
  v1.19.6)  EXPECTED_SHA256="47734e08968b30cc22a0bffb6d9feeed76ad4aa743213a12122040392d09a057" ;;
  v2.2.7)   EXPECTED_SHA256="89a6cee227b54bc011179c528a5e63176032462b1a5e21723b616801cddc2ca7" ;;
  v2.3.2)   EXPECTED_SHA256="563b5d663637226b6e3bb4bb6803281bc39b0d2cd88db06d674b6420aab009b0" ;;
  v2.4.0)   EXPECTED_SHA256="66cf6adeb02fbfe9ccbb1f6497fcf46cecf2d299a1dc3a7a32e01ea30ff20201" ;;
  v2.4.6)   EXPECTED_SHA256="fea03236fe825c9fcdebe879dc227d88031580656769fb38742ccdd7cce90fa9" ;;
  *)
    echo "error: no pinned SHA256 for ${VERSION}; add one to download-opencode.sh before adding it to the compat matrix" >&2
    exit 1
    ;;
esac

mkdir -p "${WORK}"

verify_pinned() {
  local actual
  actual="$(sha256sum "${TAR}" | awk '{print $1}')"
  if [ "${actual}" != "${EXPECTED_SHA256}" ]; then
    echo "error: ${VERSION} tarball SHA256 mismatch (got ${actual}, pinned ${EXPECTED_SHA256})" >&2
    exit 1
  fi
  echo "verified pinned SHA256 for ${VERSION}"
}

check_published() {
  local code line published
  code="$(curl -sSL -o "${WORK}/SHA256SUMS" -w '%{http_code}' "${BASE}/SHA256SUMS" || echo 000)"
  case "${code}" in
    200)
      line="$(grep -E '^[0-9a-f]{64}  opencode-linux-x64\.tar\.gz$' "${WORK}/SHA256SUMS" || true)"
      if [ -z "${line}" ]; then
        echo "error: published SHA256SUMS for ${VERSION} does not list opencode-linux-x64.tar.gz" >&2
        exit 1
      fi
      published="$(awk '{print $1}' <<<"${line}")"
      if [ "${published}" != "${EXPECTED_SHA256}" ]; then
        echo "error: published SHA256 (${published}) disagrees with pinned SHA256 (${EXPECTED_SHA256}) for ${VERSION}" >&2
        exit 1
      fi
      ;;
    404)
      echo "::warning::${VERSION} publishes no SHA256SUMS; relying on the pinned hash alone"
      ;;
    *)
      echo "error: fetching SHA256SUMS for ${VERSION} failed (http ${code})" >&2
      exit 1
      ;;
  esac
}

if [ -x "${WORK}/opencode" ] && [ -f "${TAR}" ]; then
  # Cache hit: still verify the restored tarball against the pin.
  verify_pinned
else
  curl -fsSL -o "${TAR}" "${BASE}/opencode-linux-x64.tar.gz"
  check_published
  verify_pinned
  tar -xzf "${TAR}" -C "${WORK}"
fi

"${WORK}/opencode" --version

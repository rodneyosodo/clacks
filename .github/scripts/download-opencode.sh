#!/usr/bin/env bash
# Download a specific opencode release binary (linux x64) for compat tests.
#
# Usage: download-opencode.sh <version e.g. v2.4.6> <dest-dir>
#
# Verifies the tarball against the release SHA256SUMS when the release
# publishes one (older releases do not). Extracts the `opencode` binary
# into <dest-dir>/opencode-<version>/opencode.
set -euo pipefail

VERSION="${1:?usage: download-opencode.sh <version> <dest-dir>}"
DEST="${2:?usage: download-opencode.sh <version> <dest-dir>}"
BASE="https://github.com/anomalyco/opencode/releases/download/${VERSION}"
WORK="${DEST}/opencode-${VERSION}"
mkdir -p "${WORK}"

if [ ! -x "${WORK}/opencode" ]; then
  curl -fsSL -o "${WORK}/opencode-linux-x64.tar.gz" "${BASE}/opencode-linux-x64.tar.gz"
  if curl -fsSL -o "${WORK}/SHA256SUMS" "${BASE}/SHA256SUMS"; then
    (cd "${WORK}" && sha256sum --ignore-missing -c SHA256SUMS)
  else
    echo "::warning::${VERSION} publishes no SHA256SUMS; skipping checksum verification"
  fi
  tar -xzf "${WORK}/opencode-linux-x64.tar.gz" -C "${WORK}"
fi

"${WORK}/opencode" --version

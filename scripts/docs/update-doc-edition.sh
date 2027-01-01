#!/usr/bin/env bash
# Write docs/doc-edition.md from Cargo workspace version and git metadata.
set -euo pipefail
source "$(dirname "$0")/env.sh"
cd "${REPO_ROOT}"

WS_VERSION="$(awk -F'"' '/^version = / {print $2; exit}' Cargo.toml)"
GIT_DESCRIBE="$(git describe --tags --always --dirty 2>/dev/null || git rev-parse --short HEAD)"
GIT_SHA="$(git rev-parse HEAD)"
BUILD_UTC="$(date -u +%Y-%m-%dT%H:%M:%SZ)"

cat >docs/doc-edition.md <<EOF
# Documentation edition

This mdBook is built from the **same commit** as the \`prqnt\` sources in this repository. It is not a separate release artifact.

| Field | Value |
| --- | --- |
| Cargo workspace version | \`${WS_VERSION}\` |
| Git describe | \`${GIT_DESCRIBE}\` |
| Commit | \`${GIT_SHA}\` |
| Doc build (UTC) | \`${BUILD_UTC}\` |
| Published path | \`/PARQONAUT/\` on sempervent GitHub Pages |
| Latest GitHub Release tag | See [releases](https://github.com/sempervent/PARQONAUT/releases) (may differ from \`${WS_VERSION}\` on \`main\`) |

**How to read version claims:** User-facing capability lists in [Overview](./README.md) and [Changelog](./changelog.md) apply to the commit above. Hosted Pages on \`main\` may trail or lead the latest Release tag; compare this table to the tag you installed (\`cargo install --git … --tag …\`).

**CLI truth check:** \`prqnt --version\` reports the built binary version from this workspace.
EOF

echo "wrote docs/doc-edition.md (${WS_VERSION}, ${GIT_DESCRIBE})"
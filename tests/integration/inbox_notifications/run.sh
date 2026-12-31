#!/bin/sh
# Reproducible cross-service acceptance harness for COD-503.
#
# Required executables:
#   RITE_BIN      built from this repository at the working revision
#   IRIS_BIN      iris serve, built from the pinned Iris revision
#   IRIS_MCP_BIN  iris-mcp stdio server, built from the same Iris revision
#   HOOKS_BIN     iris-claude-hooks, built from the same Iris revision
#
# Defaults point at target/debug/rite for Rite and the hosted pinned Iris
# build paths. Override with the environment variables above, or pass
# --rite-bin/--iris-bin/--iris-mcp-bin/--hooks-bin.
set -eu

ROOT=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
if [ -z "${TMPDIR:-}" ] && [ -d /opt/data/tmp ]; then
  TMPDIR=/opt/data/tmp
  export TMPDIR
fi

exec python3 "$ROOT/harness.py" "$@"

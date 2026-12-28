#!/usr/bin/env bash
set -euo pipefail

usage() {
  cat <<'EOF'
Usage: scripts/build-temporal-server.sh TEMPORAL_CHECKOUT [OUTPUT]

Build the MongoDB-enabled Temporal Server entry point against a local Temporal
source checkout, using a temporary Go workspace. The checkouts stay separate
and no go.mod, go.sum, or persistent go.work files are changed.

OUTPUT defaults to ./bin/temporal-server-mongodb in this repository.
EOF
}

if [[ $# -lt 1 || $# -gt 2 || "$1" == "-h" || "$1" == "--help" ]]; then
  usage
  [[ $# -ge 1 && ( "$1" == "-h" || "$1" == "--help" ) ]] && exit 0
  exit 2
fi

script_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
plugin_dir="$(cd -- "$script_dir/.." && pwd)"
if [[ ! -d "$1" ]]; then
  echo "error: Temporal checkout directory does not exist: $1" >&2
  exit 1
fi
temporal_dir="$(cd -- "$1" && pwd)"
output="${2:-$plugin_dir/bin/temporal-server-mongodb}"

if [[ ! -f "$temporal_dir/go.mod" ]] || ! grep -Eq '^module go\.temporal\.io/server[[:space:]]*$' "$temporal_dir/go.mod"; then
  echo "error: $temporal_dir is not a go.temporal.io/server module checkout" >&2
  exit 1
fi
if [[ ! -f "$temporal_dir/common/testx/go.mod" ]]; then
  echo "error: missing Temporal local replacement module: $temporal_dir/common/testx/go.mod" >&2
  exit 1
fi

mkdir -p "$(dirname -- "$output")"
output="$(cd -- "$(dirname -- "$output")" && pwd)/$(basename -- "$output")"
workspace_dir="$(mktemp -d "${TMPDIR:-/tmp}/temporal-mongodb-workspace.XXXXXX")"
trap 'rm -rf "$workspace_dir"' EXIT

echo "Building MongoDB-enabled Temporal Server from $temporal_dir"
if git -C "$temporal_dir" rev-parse --is-inside-work-tree >/dev/null 2>&1; then
  echo "Temporal source revision: $(git -C "$temporal_dir" describe --tags --always --dirty)"
fi
echo "Build output: $output"

(
  cd "$workspace_dir"
  unset GOWORK
  go work init "$temporal_dir" "$plugin_dir"
  go work use "$temporal_dir/common/testx"
)

(
  cd "$plugin_dir"
  GOWORK="$workspace_dir/go.work" go build -o "$output" ./cmd/temporal-server
)

echo "Built $output"

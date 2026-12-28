#!/usr/bin/env bash
set -euo pipefail

dotnet="$(dirname "$0")/dotnet-original"
if [[ $# == 0 || ${1##*/} != GitHubActionAnalyzer.MultiOS.dll ]]; then
  exec "$dotnet" "$@"
fi

# Keep the original analyzer report and stderr. Only omit missing obj source paths from stdout.
"$dotnet" "$@" | "$dotnet" "$(dirname "$0")/filter/ndepend-console.dll"

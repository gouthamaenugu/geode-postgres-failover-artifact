#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
[[ "$(uname -s)" == Linux ]]
mode="${1:?choose --smoke, --counted, or --adaptive-smoke}"
[[ "$mode" == --smoke || "$mode" == --counted || "$mode" == --adaptive-smoke || "$mode" == --adaptive-counted || "$mode" == --adaptive-supplement ]]
delegation=()
if [[ "$mode" == --adaptive-* ]]; then delegation=(-p Delegate=yes); fi
unit="geode-distributed-operating-$(date -u +%Y%m%d%H%M%S)-$$"
exec sudo -n systemd-run --unit="$unit" --wait --pipe --collect \
    -p "User=$(id -un)" -p "Group=$(id -gn)" -p "WorkingDirectory=$PWD" \
    "${delegation[@]}" -p CPUAccounting=yes -p IOAccounting=yes -p CPUQuota=200% \
    -p CPUQuotaPeriodSec=100ms --setenv="HOME=$HOME" \
    "$PWD/.venv/bin/python" -u "$PWD/src/operating_challenge.py" "$@"

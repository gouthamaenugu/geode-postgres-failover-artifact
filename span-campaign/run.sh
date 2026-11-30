#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
[[ "$(uname -s)" == Linux ]]
unit="geode-distributed-controlled-$(date -u +%Y%m%d%H%M%S)-$$"
exec sudo -n systemd-run --unit="$unit" --wait --pipe --collect \
    -p "User=$(id -un)" -p "Group=$(id -gn)" -p "WorkingDirectory=$PWD" \
    -p Delegate=yes -p CPUAccounting=yes -p IOAccounting=yes -p CPUQuota=200% \
    -p CPUQuotaPeriodSec=100ms --setenv="HOME=$HOME" \
    "$PWD/.venv/bin/python" -u "$PWD/span-campaign/campaign.py" "$@"

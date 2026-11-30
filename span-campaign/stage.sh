#!/usr/bin/env bash
# Use only after the allocation owner releases the serialized test slot.
set -euo pipefail
cd "$(dirname "$0")/.."
config="${1:?pass the owner-supplied host-key-checked SSH config}"
driver="${2:?pass the winner alias}"
remote=(ssh -o BatchMode=yes -o StrictHostKeyChecking=yes -F "$config" "$driver")
stage="$("${remote[@]}" 'set -eu
  work=$(mktemp -d "$HOME/controlled-sweep.XXXXXXXX")
  cp -R "$HOME/study/src" "$HOME/study/geode" "$HOME/study/wal_reader" "$work/"
  ln -s "$HOME/study/.tools" "$work/.tools"
  ln -s "$HOME/study/.venv" "$work/.venv"
  ln -s "$HOME/study/results" "$work/results"
  printf "%s\n" "$work"')"
[[ "$stage" =~ ^/[A-Za-z0-9._/-]+/controlled-sweep\.[A-Za-z0-9]+$ ]]
tar -cf - span-campaign/{audit.py,campaign.py,prepare_trial.py,span_residency.py,split_wal.py,run.sh,PROTOCOL.md} src/controlled_span.py |
    "${remote[@]}" "cd '$stage' && tar -xf - && .venv/bin/python span-campaign/prepare_trial.py . && .venv/bin/python -m py_compile src/controlled_span_trial.py span-campaign/*.py" >&2
printf "%s\n" "$stage"

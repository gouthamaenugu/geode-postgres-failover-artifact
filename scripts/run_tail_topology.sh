#!/usr/bin/env bash
# Run inside the existing two-disk Colima guest. The directory argument must be
# private to this run and contain raw-sample/ and linux_tail_topology.py.
set -euo pipefail
root=$(cd "${1:?study input directory}" && pwd)
cd "$root"
second=$(sudo -n mktemp -d /mnt/lima-colima-geode-split-db/wal-study.XXXXXXXX)
sudo -n chown "$(id -u):$(id -g)" "$second"
trap 'rm -rf "$second/wal"; sudo -n rmdir "$second"' EXIT
reader=$(find "$HOME/geode-split/.tools/wal-reader" -name 'pg18-read-tail-*' -type f | head -1)
test -x "$reader"
mkdir "$root/wal"
for f in "$root"/raw-sample/*.gz; do
    name=$(basename "$f" .gz)
    gzip -dc "$f" > "$root/wal/$name"
done
mkdir "$second/wal"
cp "$root"/wal/* "$second/wal/"
dd if=/dev/urandom of="$root/probe.bin" bs=1M count=32 conv=fsync status=none
sync
for block in 1 2; do
    models=(shared isolated iops)
    if [[ "$block" == 2 ]]; then models=(iops isolated shared); fi
    for model in "${models[@]}"; do
        wal="$root/wal"
        devices=(--device 253:0)
        props=(-p 'IOReadBandwidthMax=/dev/vda 11010048')
        if [[ "$model" == isolated ]]; then
            wal="$second/wal"
            props+=(-p 'IOReadBandwidthMax=/dev/vdb 11010048')
            devices+=(--device 253:16)
        elif [[ "$model" == iops ]]; then
            props=(-p 'IOReadIOPSMax=/dev/vda 500')
        fi
        sudo -n systemd-run --quiet --wait --pipe --collect -p "User=$(id -un)" -p IOAccounting=yes \
            "${props[@]}" /usr/bin/python3 "$root/linux_tail_topology.py" \
            --fixture "$root/raw-sample" --probe "$root/probe.bin" --wal "$wal" --reader "$reader" \
            --model "$model" --block "$block" --log "$root/observations.jsonl" "${devices[@]}"
    done
done

#!/usr/bin/env bash
# Builds MP4 and copies its binaries, the eye's address, and the demo datasets to every VM.
# DKVS itself (and dkvs-machines.toml) is deployed by ../../../scripts/deploy_mp.sh.
set -euo pipefail
cd "$(dirname "$0")"
source common.sh

BIN=${BIN:-../../../target/release}
DATA_DIR=${DATA_DIR:-/tmp/mp4data}
DATA_URL=https://courses.grainger.illinois.edu/cs425/fa2026/MP/MP4-data.zip

cargo build --release -p drainstorm-cell -p drainstorm-eye -p drainstorm-repl -p drainstorm-drop

if [[ ! -f $DATA_DIR/dataset1.csv ]]; then
  mkdir -p "$DATA_DIR"
  curl -sSfL -o "$DATA_DIR/MP4-data.zip" "$DATA_URL"
  unzip -o -q "$DATA_DIR/MP4-data.zip" -d "$DATA_DIR"
fi

eye_toml=$(mktemp)
printf 'hostname = "fa26-cs425-c%03d.cs.illinois.edu"\nport = %d\nmachine_number = %d\n' \
  "$LEADER" "$EYE_PORT" "$LEADER" > "$eye_toml"

pids=()
for i in $VMS; do
  scp -q "$BIN"/{drainstorm-cell,drainstorm-eye,drainstorm-repl,drainstorm_source,grep,count_by_column,fields,identity} \
    "$DATA_DIR"/dataset{1,2}.csv "$(host "$i"):~/" &
  pids+=("$!")
  scp -q "$eye_toml" "$(host "$i"):~/eye.toml" &
  pids+=("$!")
done
status=0
for pid in "${pids[@]}"; do
  wait "$pid" || status=1
done
rm -f "$eye_toml"
[[ $status -eq 0 ]] && echo "deployed to VMs: $VMS"
exit "$status"

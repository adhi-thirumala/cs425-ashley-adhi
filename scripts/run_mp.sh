#!/usr/bin/env bash

if [[ $# -lt 1 ]]; then
    echo "Not enough args; usage: ./run_mp.sh <machine_number> [port] [RUST_LOG]"
    exit 1
fi

machine="$1"
port="${2:-8080}"
rust_log="${3:-}"

if [[ -n "$rust_log" ]]; then
    remote_cmd="RUST_LOG=$(printf '%q' "$rust_log") ./dgrep serve --port $port --machine-number $machine > dgrep.log 2>&1"
else
    remote_cmd="./dgrep serve --port $port --machine-number $machine > dgrep.log 2>&1"
fi

ssh "425-VM$machine" "$remote_cmd" &
sleep 0.1   # sorry adhi
echo -n "Machine $machine - PID: "
ssh "425-VM$machine" "pgrep dgrep"
echo

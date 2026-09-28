#!/usr/bin/env bash

if [[ $# -ne 1 ]]; then
    echo "Usage: ./kill_vm.sh <machine_number>"
    exit 1
fi

machine="$1"
host="425-VM$machine"
session="machine-$machine"

stopped_pids=$(ssh "$host" "
    pids=\"\$(pgrep -x dgrep; pgrep -x dgroup-member)\"
    tmux kill-session -t '$session' 2>/dev/null || true
    pkill -x dgrep 2>/dev/null || true
    pkill -x dgroup-member 2>/dev/null || true
    echo \"\$pids\"
")

echo "($machine, $stopped_pids)"

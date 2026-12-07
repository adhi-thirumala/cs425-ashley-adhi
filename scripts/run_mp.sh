#!/usr/bin/env bash

if [[ $# -lt 1 ]]; then
    echo "Not enough args; usage: ./run_mp.sh <machine_number> [dgrep_port] [RUST_LOG] [dgroup_port]"
    exit 1
fi

machine="$1"
dgrep_port="${2:-8080}"
rust_log="${3:-}"
dgroup_port="${4:-8081}"
host="425-VM$machine"
session="machine-$machine"

printf -v args '%q ' "$machine" "$dgrep_port" "$rust_log" "$dgroup_port"
ssh "$host" "bash -s -- $args" <<'REMOTE'
machine="$1"
dgrep_port="$2"
rust_log="$3"
dgroup_port="$4"
session="machine-$machine"

tmux kill-session -t "$session" 2>/dev/null || true
pkill -x dgrep 2>/dev/null || true
pkill -x dkvs 2>/dev/null || true
sleep 0.2
# io_uring is disabled again on every VM boot, and dkvs's storage engine needs it
echo npre442 | sudo -S -p '' sysctl -q kernel.io_uring_disabled=0

rust_env=""
if [[ -n "$rust_log" ]]; then
    printf -v rust_env 'env RUST_LOG=%q ' "$rust_log"
fi

printf -v member_cmd \
    'exec %s./dkvs --port %q --machine-num %q --replication 3 -r 2 -w 2 --machines dkvs-machines.toml --introducer dgroup-config.toml' \
    "$rust_env" "$dgroup_port" "$machine"
printf -v tail_cmd 'exec tail -F %q' "machine.$machine.log"
printf -v dgrep_cmd \
    'exec %s./dgrep serve --port %q --machine-number %q' \
    "$rust_env" "$dgrep_port" "$machine"

member_pane="$(tmux new-session -d -P -F '#{pane_id}' -s "$session" "$member_cmd")"
tail_pane="$(tmux split-window -h -P -F '#{pane_id}' -t "$member_pane" "$tail_cmd")"
tmux split-window -v -t "$tail_pane" "$dgrep_cmd"
tmux select-pane -t "$member_pane"
REMOTE

echo "Machine $machine: tmux attach -t $session"

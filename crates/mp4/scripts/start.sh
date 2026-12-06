#!/usr/bin/env bash
# (Re)starts a cell on every VM, and the eye on LEADER, each in tmux session `drainstorm`
# (`ssh 425-VM<i> -t tmux attach -t drainstorm`). Final-stage output prints in the cell's pane.
# Audit trails go to ~/audit/ on each VM. Start DKVS first (../../../scripts/deploy_mp.sh).
cd "$(dirname "$0")"
source common.sh

for i in $VMS; do
  ssh "$(host "$i")" "bash -s -- $i $LEADER" <<'REMOTE' &
vm="$1"
leader="$2"
tmux kill-session -t drainstorm 2>/dev/null || true
pkill -x drainstorm-cell 2>/dev/null || true
pkill -x drainstorm-eye 2>/dev/null || true
pkill -f '^\./(grep|count_by_column|fields|identity|drainstorm_source) ' 2>/dev/null || true
rm -f /tmp/drainstorm_drop_*.sock
sleep 0.2
tmux new-session -d -s drainstorm \
  "./drainstorm-cell --vm $vm --machines dkvs-machines.toml --leader $leader"
tmux set-option -t drainstorm remain-on-exit on
if [[ $vm == "$leader" ]]; then
  tmux split-window -h -t drainstorm "./drainstorm-eye --machines dkvs-machines.toml"
fi
echo "VM $vm: started cell$([[ $vm == "$leader" ]] && echo ' + eye')"
REMOTE
done
wait

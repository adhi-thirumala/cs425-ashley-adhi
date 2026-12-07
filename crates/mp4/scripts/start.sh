#!/usr/bin/env bash
# (Re)starts a cell on every VM, in tmux session `drainstorm` on its own tmux server (socket
# `drainstorm`, so nothing that happens to it can touch the DKVS tmux sessions):
#   ssh 425-VM<i> -t tmux -L drainstorm attach
# Final-stage output prints in the cell's pane, which stays open (with the exit status) if the
# cell exits. The eye runs on LEADER in the background, logging to ~/eye.log.
# Audit trails go to ~/audit/ on each VM. Start DKVS first (../../../scripts/deploy_mp.sh).
cd "$(dirname "$0")"
source common.sh

for i in $VMS; do
  ssh "$(host "$i")" "bash -s -- $i $LEADER" <<'REMOTE' &
vm="$1"
leader="$2"
tmux -L drainstorm kill-server 2>/dev/null || true
pkill -x drainstorm-cell 2>/dev/null || true
pkill -x drainstorm-eye 2>/dev/null || true
pkill -f '^\./(grep|count_by_column|fields|identity|drainstorm_source) ' 2>/dev/null || true
rm -f /tmp/drainstorm_drop_*.sock
sleep 0.2
if [[ $vm == "$leader" ]]; then
  nohup ./drainstorm-eye --machines dkvs-machines.toml >> eye.log 2>&1 < /dev/null &
fi
tmux -L drainstorm new-session -d -s drainstorm \
  "./drainstorm-cell --vm $vm --machines dkvs-machines.toml --leader $leader; echo \"cell exited: \$?\"; sleep infinity"
echo "VM $vm: started cell$([[ $vm == "$leader" ]] && echo ' + eye')"
REMOTE
done
wait

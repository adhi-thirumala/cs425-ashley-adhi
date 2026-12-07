#!/usr/bin/env bash
# Builds MP4 and copies to every VM: its binaries, the machines file (cells, the eye and the repl
# read it for DKVS and cell addresses), eye.toml (the eye's address, LEADER = VM1 by default), and
# the demo datasets. Every VM can then run a cell and the repl; only LEADER runs the eye.
# The DKVS servers themselves are deployed and started by ../../../scripts/deploy_mp.sh.
#
# The ews jump host is slow (well under 1 MB/s), so everything goes to LEADER once, compressed,
# and LEADER copies it on to the other VMs over the cluster network (with its own ssh key, which
# this script authorizes on every VM the first time).
set -euo pipefail
cd "$(dirname "$0")"
source common.sh

BIN=${BIN:-../../../target/release}
MACHINES=${MACHINES:-../../mp3/machines.toml}
DATA_DIR=${DATA_DIR:-/tmp/mp4data}
DATA_URL=https://courses.grainger.illinois.edu/cs425/fa2026/MP/MP4-data.zip

cargo build --release -p drainstorm-cell -p drainstorm-eye -p drainstorm-repl -p drainstorm-drop

if [[ ! -f $DATA_DIR/dataset1.csv ]]; then
  mkdir -p "$DATA_DIR"
  curl -sSfL -o "$DATA_DIR/MP4-data.zip" "$DATA_URL"
  unzip -o -q "$DATA_DIR/MP4-data.zip" -d "$DATA_DIR"
fi

# LEADER's key, authorized on every VM
leader=$(host "$LEADER")
pubkey=$(ssh "$leader" '[[ -f ~/.ssh/id_ed25519 ]] || ssh-keygen -q -t ed25519 -N "" -f ~/.ssh/id_ed25519; cat ~/.ssh/id_ed25519.pub')
for i in $VMS; do
  ssh "$(host "$i")" "grep -qxF '$pubkey' ~/.ssh/authorized_keys || echo '$pubkey' >> ~/.ssh/authorized_keys" &
done
wait

stage=$(mktemp -d)
printf 'hostname = "fa26-cs425-c%03d.cs.illinois.edu"\nport = %d\nmachine_number = %d\n' \
  "$LEADER" "$EYE_PORT" "$LEADER" > "$stage/eye.toml"
cp "$MACHINES" "$stage/dkvs-machines.toml"
cp "$BIN"/{drainstorm-cell,drainstorm-eye,drainstorm-repl,drainstorm_source,grep,count_by_column,fields,identity} \
  "$DATA_DIR"/dataset{1,2}.csv "$stage/"
tar -C "$stage" -cJf "$stage.tar.xz" .
rm -rf "$stage"
scp -q "$stage.tar.xz" "$leader:~/mp4-deploy.tar.xz"
rm -f "$stage.tar.xz"

# a rename puts each file in place even while the old binary is running
vms=$(printf 'fa26-cs425-c%03d.cs.illinois.edu ' $VMS)
ssh "$leader" "bash -s -- $vms" <<'REMOTE'
status=0
for vm in "$@"; do
  {
    scp -q -o BatchMode=yes -o StrictHostKeyChecking=accept-new ~/mp4-deploy.tar.xz "$vm:~/mp4-deploy.tar.xz" &&
      ssh -o BatchMode=yes "$vm" 'rm -rf ~/.deploy && mkdir ~/.deploy && tar -C ~/.deploy -xJf ~/mp4-deploy.tar.xz &&
        mv -f ~/.deploy/* ~/ && rm -rf ~/.deploy ~/mp4-deploy.tar.xz' &&
      echo "deployed to $vm"
  } &
done
for job in $(jobs -p); do wait "$job" || status=1; done
exit "$status"
REMOTE

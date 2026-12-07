#!/usr/bin/env bash
# repl.sh [vm]: opens the interactive RainStorm repl on VM `vm` (default SOURCE_VM). Any VM works:
# a RainStorm command typed there runs its source task on that VM, reading the input file from
# that VM's home directory. The repl finds the eye (LEADER) through eye.toml.
cd "$(dirname "$0")"
source common.sh
vm=${1:-$SOURCE_VM}
ssh -t "$(host "$vm")" "./drainstorm-repl --machine-num $vm --machines dkvs-machines.toml --eye eye.toml"

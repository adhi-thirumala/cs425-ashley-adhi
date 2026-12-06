#!/usr/bin/env bash
# Settings shared by the MP4 scripts. Override any of them from the environment.

VMS=${VMS:-"1 2 3 4 5 6 7 8 9 10"}
# the eye (leader) runs here
LEADER=${LEADER:-1}
# RainStorm is invoked here, so the source task runs here and reads its input file from here
SOURCE_VM=${SOURCE_VM:-1}
EYE_PORT=${EYE_PORT:-6768}

host() { echo "425-VM$1"; }

# rs <command> [args...]: runs one RainStorm repl command on SOURCE_VM, e.g. `rs list_tasks`
rs() {
  local quoted
  printf -v quoted '%q ' "$@"
  ssh "$(host "$SOURCE_VM")" \
    "./drainstorm-repl --machine-num $SOURCE_VM --machines dkvs-machines.toml --eye eye.toml -- $quoted"
}

# quote <word>: one op_args word, quoted for the repl's shell-style splitting
quote() { printf '%q' "$1"; }

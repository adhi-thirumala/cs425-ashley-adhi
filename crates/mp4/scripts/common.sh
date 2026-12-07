#!/usr/bin/env bash
# Settings shared by the MP4 scripts. Override any of them from the environment.

VMS=${VMS:-"1 2 3 4 5 6 7 8 9 10"}
# the eye (leader) runs here
LEADER=${LEADER:-1}
# RainStorm is invoked here, so the source task runs here and reads its input file from here
SOURCE_VM=${SOURCE_VM:-1}
EYE_PORT=${EYE_PORT:-6768}

host() { echo "425-VM$1"; }

# VMs are reached through the ews jump host, which resets connections when many open at once:
# reuse one multiplexed connection per VM, and retry connection failures. The master connection
# is started on its own, detached from our stdout, so `./script | tail` doesn't wait on it
SSH_OPTS=(-o BatchMode=yes -o "ControlPath=/tmp/mp4-ssh-%C" -o ServerAliveInterval=15)
ensure_master() {
  local attempt
  command ssh "${SSH_OPTS[@]}" -O check "$1" 2>/dev/null && return 0
  for attempt in 1 2 3 4 5; do
    command ssh "${SSH_OPTS[@]}" -o ControlMaster=yes -o ControlPersist=900 -fN "$1" \
      </dev/null >/dev/null 2>&1 && return 0
    command ssh "${SSH_OPTS[@]}" -O check "$1" 2>/dev/null && return 0
    sleep "$attempt"
  done
  return 255
}
# usage: ssh <host> [command...]  (host first)
ssh() {
  ensure_master "$1" || return 255
  command ssh "${SSH_OPTS[@]}" "$@"
}
# usage: scp [-q] <files...> <host>:<path>
scp() {
  ensure_master "${!#%%:*}" || return 1
  command scp "${SSH_OPTS[@]}" "$@"
}

# rs <command> [args...]: runs one RainStorm repl command on SOURCE_VM, e.g. `rs list_tasks`
rs() {
  local quoted
  printf -v quoted '%q ' "$@"
  ssh "$(host "$SOURCE_VM")" \
    "./drainstorm-repl --machine-num $SOURCE_VM --machines dkvs-machines.toml --eye eye.toml -- $quoted"
}

# quote <word>: one op_args word, quoted for the repl's shell-style splitting
quote() { printf '%q' "$1"; }

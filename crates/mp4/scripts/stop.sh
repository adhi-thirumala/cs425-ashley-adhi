#!/usr/bin/env bash
# Stops every MP4 process (cells, eye, drops) on every VM. DKVS keeps running.
cd "$(dirname "$0")"
source common.sh

for i in $VMS; do
  ssh "$(host "$i")" "tmux kill-session -t drainstorm 2>/dev/null;
    pkill -x drainstorm-cell; pkill -x drainstorm-eye;
    pkill -f '^\./(grep|count_by_column|fields|identity|drainstorm_source) '; echo 'VM $i: stopped'" &
done
wait

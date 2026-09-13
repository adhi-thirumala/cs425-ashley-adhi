#!/usr/bin/env bash

pids=()

for i in {1..10}; do
    scp ../mp1/target/x86_64-unknown-linux-gnu/release/dgrep "425-VM$i:~/dgrep" &
    pids+=("$!")
done

status=0
for pid in "${pids[@]}"; do
    wait "$pid" || status=1
done

exit "$status"

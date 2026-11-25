#!/usr/bin/env bash

pids=()

if [[ $1 == "macos" ]]; then
for i in {1..10}; do
    scp ../target/x86_64-unknown-linux-gnu/release/dgrep "425-VM$i:~/dgrep" &
    pids+=("$!")
    scp ../target/x86_64-unknown-linux-gnu/release/dkvs "425-VM$i:~/dkvs" &
    pids+=("$!")
    scp ../crates/mp3/machines.toml "425-VM$i:~/dkvs-machines.toml" &
    pids+=("$!")
    scp ../crates/mp2/config.toml "425-VM$i:~/dgroup-config.toml"&
    pids+=("$!")
    scp ../crates/mp1/config.toml "425-VM$i:~/config.toml" &
    pids+=("$!")
done
else
for i in {1..10}; do
    scp ../target/release/dgrep "425-VM$i:~/dgrep" &
    pids+=("$!")
    scp ../target/release/dkvs "425-VM$i:~/dkvs" &
    pids+=("$!")
    scp ../crates/mp3/machines.toml "425-VM$i:~/dkvs-machines.toml" &
    pids+=("$!")
    scp ../crates/mp2/config.toml "425-VM$i:~/dgroup-config.toml"&
    pids+=("$!")
    scp ../crates/mp1/config.toml "425-VM$i:~/config.toml" &
    pids+=("$!")
done
fi


status=0
for pid in "${pids[@]}"; do
    wait "$pid" || status=1
done

exit "$status"

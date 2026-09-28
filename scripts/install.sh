#!/usr/bin/env bash

pids=()

if [[ $1 == "macos" ]]; then
for i in {1..10}; do
    scp ../target/x86_64-unknown-linux-gnu/release/dgrep "425-VM$i:~/dgrep" &
    scp ../target/x86_64-unknown-linux-gnu/release/dgroup-member "425-VM$i:~/dgroup-member" &
    scp ../crates/mp2/config.toml "425-VM$i:~/dgroup-config.toml"&
    pids+=("$!")
done
else
for i in {1..10}; do
    scp ../target/release/dgrep "425-VM$i:~/dgrep" &
    scp ../target/release/dgroup-member "425-VM$i:~/dgroup-member" &
    scp ../crates/mp2/config.toml "425-VM$i:~/dgroup-config.toml"&
    pids+=("$!")
done
fi


status=0
for pid in "${pids[@]}"; do
    wait "$pid" || status=1
done

exit "$status"

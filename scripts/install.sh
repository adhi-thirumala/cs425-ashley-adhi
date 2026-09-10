#!/usr/bin/bash

for i in {1..10}; do
    scp ../mp1/target/release/dgrep 425-VM$i:~/dgrep &
done

#!/usr/bin/env bash

for i in {1..10}; do
    ./kill_vm.sh $i
done
./install.sh
for i in {1..10}; do
    ./run_mp.sh $i $1 $2
done

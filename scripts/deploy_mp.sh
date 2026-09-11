#!/usr/bin/bash
for i in {1..10}; do
    ./kill_vm.sh $i
    ./install.sh
    ./run_mp $i
done

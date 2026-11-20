#!/usr/bin/env bash
# Wipe DKVS storage (~/dkvs.db*) and restart dkvs on the given VMs (default: all 10).
# Destructive and opt-in only: nothing else calls this. Normal restarts (run_mp.sh,
# deploy_mp.sh, kill_health.sh + run_mp.sh) keep stored data, as the spec requires.
#
# Usage: ./reset_storage.sh [-y] [machine_number ...]

yes=0
if [[ $1 == "-y" ]]; then
    yes=1
    shift
fi
machines=("$@")
if [[ ${#machines[@]} -eq 0 ]]; then
    machines=({1..10})
fi

if [[ $yes -ne 1 ]]; then
    read -r -p "Delete ALL stored keys on VMs ${machines[*]}? Type 'yes' to continue: " answer
    [[ $answer == "yes" ]] || { echo "aborted"; exit 1; }
fi

# stop first: deleting the files under a running dkvs would leave it serving stale in-memory state
for i in "${machines[@]}"; do
    ./kill_vm.sh "$i" &
done
wait

for i in "${machines[@]}"; do
    ssh "425-VM$i" 'rm -rf ~/dkvs.db ~/dkvs.db-*' &
done
wait

# restart VM1 (the introducer) first if it was reset, then the rest
for i in "${machines[@]}"; do
    [[ $i == 1 ]] && ./run_mp.sh 1 && sleep 3
done
for i in "${machines[@]}"; do
    [[ $i != 1 ]] && ./run_mp.sh "$i"
done

echo "storage reset on VMs ${machines[*]}"

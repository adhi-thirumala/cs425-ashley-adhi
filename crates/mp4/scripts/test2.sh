#!/usr/bin/env bash
# Test 2: Application 1 again, exactly-once, killing a task mid-run (by hand, one command at a
# time): ./cmd.sh list_tasks, then ./cmd.sh kill_task <vm> <pid> on a ./grep task.
# Usage: PATTERN=Bicycle N=2 ./test2.sh. Compare against Test 1's output with check_output.sh.
cd "$(dirname "$0")"
source common.sh

PATTERN=${PATTERN:?set PATTERN (pattern A)}
N=${N:?set N (the group-by column, from 0)}
DEST=${DEST:-test2_$(date +%H%M%S)}
RATE=${RATE:-100}

rs RainStorm 2 3 ./grep "$(quote "$PATTERN")" ./count_by_column "$N --partition-column $N --stateful" \
  --input_src_file dataset1.csv --dkvs_dest_file "$DEST" --exactly_once --input_rate "$RATE"
echo "DKVS_dest_file: $DEST"

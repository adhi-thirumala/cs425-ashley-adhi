#!/usr/bin/env bash
# Test 1: Application 1 (filter lines containing PATTERN, then count by column N) on dataset 1.
# Exactly-once, no failures. Usage: PATTERN=Bicycle N=2 ./test1.sh
# Stage 2 is routed by column N (--partition-column), so each key's count lives in one task;
# --stateful keeps the aggregate out of autoscaling.
cd "$(dirname "$0")"
source common.sh

PATTERN=${PATTERN:?set PATTERN (pattern A)}
N=${N:?set N (the group-by column, from 0)}
DEST=${DEST:-test1_$(date +%H%M%S)}
RATE=${RATE:-100}

rs RainStorm 2 3 ./grep "$(quote "$PATTERN")" ./count_by_column "$N --partition-column $N --stateful" \
  --input_src_file dataset1.csv --dkvs_dest_file "$DEST" --exactly_once --input_rate "$RATE"
echo "DKVS_dest_file: $DEST"

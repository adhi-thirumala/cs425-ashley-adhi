#!/usr/bin/env bash
# Test 3: Application 2 (filter lines containing PATTERN, then output fields 0-2) on dataset 2,
# autoscaling. Usage: PATTERN=... RATE=... LW=... HW=... ./test3.sh
cd "$(dirname "$0")"
source common.sh

PATTERN=${PATTERN:?set PATTERN (pattern B)}
RATE=${RATE:?set RATE (INPUT_RATE)}
LW=${LW:?set LW}
HW=${HW:?set HW}
DEST=${DEST:-test3_$(date +%H%M%S)}

rs RainStorm 2 3 ./grep "$(quote "$PATTERN")" ./fields 0-2 \
  --input_src_file dataset2.csv --dkvs_dest_file "$DEST" --autoscale_enabled \
  --input_rate "$RATE" --lw "$LW" --hw "$HW"
echo "DKVS_dest_file: $DEST"

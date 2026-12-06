#!/usr/bin/env bash
# Test 0 (pre-test): Application 0, the identity operator, on dataset 1. Exactly-once.
# The output should be the dataset's lines: on SOURCE_VM, diff <(sort $DEST) <(sort dataset1.csv)
cd "$(dirname "$0")"
source common.sh

DEST=${DEST:-test0_$(date +%H%M%S)}
RATE=${RATE:-200}

rs RainStorm 1 3 ./identity "" \
  --input_src_file dataset1.csv --dkvs_dest_file "$DEST" --exactly_once --input_rate "$RATE"
echo "DKVS_dest_file: $DEST"

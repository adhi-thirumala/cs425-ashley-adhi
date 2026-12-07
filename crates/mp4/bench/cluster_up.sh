#!/usr/bin/env bash
# Brings everything back after the VMs reboot: DKVS (N=3, R=2, W=2) on every VM, HDFS + Spark,
# and the RainStorm cells + eye.
cd "$(dirname "$0")"
../../../scripts/run_mp.sh 1 >/dev/null
sleep 3
for i in 2 3 4 5 6 7 8 9 10; do
  ../../../scripts/run_mp.sh "$i" >/dev/null &
done
wait
echo "dkvs started"
./bigdata.sh start | sort
../scripts/start.sh | sort

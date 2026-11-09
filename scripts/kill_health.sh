#!/usr/bin/env bash

host="425-VM$1"

dgrep_pid=$(ssh $host 'dgrep_pid=$(pgrep -x dkvs); pkill -9 -x dkvs; echo "$dgrep_pid"')

echo "($1, $dgrep_pid)"

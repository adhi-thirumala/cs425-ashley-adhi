#!/usr/bin/env bash

host="425-VM$1"

dgrep_pid=$(ssh $host 'dgrep_pid=$(pgrep dgroup-member); pkill -9 dgroup-member; echo "$dgrep_pid"')

echo "($1, $dgrep_pid)"

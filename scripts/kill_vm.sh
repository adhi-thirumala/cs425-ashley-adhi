#!/usr/bin/env bash

host="425-VM$1"

dgrep_pid=$(ssh $host 'dgrep_pid=$(pgrep dgrep); pkill -9 dgrep; echo "$dgrep_pid"')

echo "($1, $dgrep_pid)"

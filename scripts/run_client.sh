#!/usr/bin/env bash

if [[ $# -lt 2 ]]; then
    echo "Not enough args; usage: ./run_client.sh <machine_number> <query>"
    exit 1
fi

machine="$1"
query="$2"

ssh "425-VM$machine" "./dgrep client --config config.toml -- \"$query\"" 
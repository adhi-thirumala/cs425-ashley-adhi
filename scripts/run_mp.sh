#! /usr/bin/bash
if [[ $# == 0 ]]; then
    echo "not enough args; usage ./run_mp.sh <machine_number> <port (optional)>"
    exit 1
fi
port=8080
if [[ $# == 2 ]]; then
    port=$2
fi
ssh 425-VM$1 "./dgrep serve --port $port --machine-number $1"&
echo -n "Machine $1 - PID: "
ssh 425-VM$1 "pgrep dgrep"

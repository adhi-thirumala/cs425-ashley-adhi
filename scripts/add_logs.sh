#!/usr/bin/env bash

for i in {1..10}; do
  scp machine.$i.log 425-VM$i:~/machine.$i.log &
done

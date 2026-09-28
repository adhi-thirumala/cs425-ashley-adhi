#!/usr/bin/env bash

for i in {1..10}; do
  ssh 425-VM$i "rm ~/machine.$i.log"
done

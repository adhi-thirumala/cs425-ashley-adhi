#!/usr/bin/env bash
# Runs one repl command on SOURCE_VM, e.g.
#   ./cmd.sh list_tasks
#   ./cmd.sh kill_task <vm> <pid>
#   ./cmd.sh dump_log <vm> <pid> <filename>
#   ./cmd.sh final_stage_output <dkvs_dest_file>
#   ./cmd.sh terminate_run
# Files it writes (dump_log, final_stage_output) land in SOURCE_VM's home directory.
cd "$(dirname "$0")"
source common.sh
rs "$@"

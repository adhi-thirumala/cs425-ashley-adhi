#!/usr/bin/env bash
# check_output.sh <dkvs_dest_file> [word...]: builds the output file with final_stage_output on
# SOURCE_VM, then shows its line count, any duplicate lines, and how many lines contain each word.
# Diff two runs (e.g. Test 2 vs Test 1) on SOURCE_VM with:
#   diff <(sort <dest1>) <(sort <dest2>)
cd "$(dirname "$0")"
source common.sh
dest=${1:?usage: check_output.sh <dkvs_dest_file> [word...]}
shift
rs final_stage_output "$dest"
printf -v words '%q ' "$@"
ssh "$(host "$SOURCE_VM")" "bash -s -- $(printf %q "$dest") $words" <<'REMOTE'
dest="$1"; shift
echo "lines: $(wc -l < "$dest")"
echo "duplicate lines (count line):"; sort "$dest" | uniq -c | awk '$1 > 1' | head -20
for w in "$@"; do echo "lines containing '$w': $(awk -v w="$w" 'index($0, w)' "$dest" | wc -l)"; done
REMOTE

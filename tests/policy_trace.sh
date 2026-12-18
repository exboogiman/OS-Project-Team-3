#!/bin/bash
# Shows the scheduling policy at work: one worker with K=1, a blocker job,
# then jobs of different priorities. Prints the server's dispatch lines.
# Usage: tests/policy_trace.sh [port]
cd "$(dirname "$0")/.." || exit 1
PORT=${1:-5001}
C="./client 127.0.0.1 $PORT"
mkdir -p tests/logs
LOG=tests/logs/policy_server.log
rm -rf jobs.log out "$LOG"

./server "$PORT" >"$LOG" 2>&1 & SPID=$!
sleep 0.3
./worker 127.0.0.1 "$PORT" 1 >/dev/null 2>&1 & WPID=$!
sleep 0.3

$C submit "sleep 40" 50 >/dev/null          # blocker: holds the only slot for 40 s
sleep 0.5
echo "submitting: low1(prio 0), mid(prio 4), low2(prio 0) now; fresh(prio 3) 37 s later"
$C submit "echo low1" 10 0 >/dev/null
$C submit "echo mid"  10 4 >/dev/null
$C submit "echo low2" 10 0 >/dev/null
sleep 37
$C submit "echo fresh" 10 3 >/dev/null
sleep 8

kill -TERM $WPID $SPID; wait 2>/dev/null
echo
grep -E "accepted|dispatch" "$LOG"

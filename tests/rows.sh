#!/bin/bash
# Runs rows 1-13 of the assignment (Details 1 §5.4 + Details 2 §4) on 127.0.0.1.
# Usage: tests/rows.sh [port]     (from the repository root)
cd "$(dirname "$0")/.." || exit 1
PORT=${1:-5000}
C="./client 127.0.0.1 $PORT"
LOGS=tests/logs
mkdir -p "$LOGS"
PASS=0
FAIL=0
SPID=
WPID=

ok()   { echo "PASS row $1: $2"; PASS=$((PASS + 1)); }
bad()  { echo "FAIL row $1: $2"; FAIL=$((FAIL + 1)); }
first(){ "$@" 2>/dev/null | head -n1; }
wait_state() {   # id expected seconds
    local i
    for ((i = 0; i < $3 * 10; i++)); do
        [ "$(first $C status "$1")" = "$1 $2" ] && return 0
        sleep 0.1
    done
    return 1
}
start_server() { ./server "$PORT" >>"$LOGS/server.log" 2>&1 & SPID=$!; sleep 0.5; }
start_worker() { ./worker 127.0.0.1 "$PORT" "${1:-1}" >>"$LOGS/worker.log" 2>&1 & WPID=$!; sleep 0.5; }
cleanup() { kill -TERM $SPID $WPID 2>/dev/null; wait 2>/dev/null; }
trap cleanup EXIT

pkill -x server 2>/dev/null; pkill -x worker 2>/dev/null; sleep 0.3
rm -rf jobs.log out "$LOGS"/*.log

# 1
make -s >/dev/null 2>&1
start_server; start_worker 1
if [ -x server ] && [ -x worker ] && [ -x client ] &&
   grep -q "server: listening on port $PORT" "$LOGS/server.log" &&
   grep -q "worker: connected to 127.0.0.1:$PORT, K=1" "$LOGS/worker.log"; then
    ok 1 "build and start lines"
else bad 1 "build or start lines"; fi

# 2
ID=$(first $C submit "echo hello" 10); sleep 2
S=$(first $C status "$ID"); F=$($C fetch "$ID")
[ "$S" = "$ID DONE 0" ] && [ "$F" = "hello" ] && ok 2 "$S / $F" || bad 2 "got '$S' / '$F'"

# 3
A=$(first $C submit "exit 3" 10); B=$(first $C submit "ls /nonexistent" 10)
wait_state "$A" "DONE 3" 5; wait_state "$B" "DONE 2" 5
SA=$(first $C status "$A"); SB=$(first $C status "$B")
[ "$SA" = "$A DONE 3" ] && [ "$SB" = "$B DONE 2" ] && $C fetch "$B" | grep -q "No such file" \
    && ok 3 "$SA / $SB" || bad 3 "got '$SA' / '$SB'"

# 4
ID=$(first $C submit "sleep 100" 2); sleep 4
S=$(first $C status "$ID")
[ "$S" = "$ID KILLED TIMEOUT" ] && ! pgrep -xf "sleep 100" >/dev/null && ok 4 "$S" || bad 4 "got '$S'"

# 5
ID=$(first $C submit "sleep 30" 60); sleep 1
S1=$(first $C status "$ID"); S2=$(first $C cancel "$ID"); sleep 0.5; S3=$(first $C status "$ID")
[ "$S1" = "$ID RUNNING" ] && [ "$S2" = "$ID CANCELLED" ] && [ "$S3" = "$ID CANCELLED" ] &&
    ! pgrep -xf "sleep 30" >/dev/null && ok 5 "$S1 / $S2 / $S3" || bad 5 "got '$S1' / '$S2' / '$S3'"

# 6
I1=$(first $C submit "sleep 3" 10); I2=$(first $C submit "sleep 3" 10); I3=$(first $C submit "sleep 3" 10)
MAX=0
for ((i = 0; i < 26; i++)); do
    N=$(pgrep -xfc "sleep 3"); [ "$N" -gt "$MAX" ] && MAX=$N
    D=0; for x in $I1 $I2 $I3; do [ "$(first $C status $x)" = "$x DONE 0" ] && D=$((D + 1)); done
    [ $D -eq 3 ] && break
    sleep 0.5
done
[ "$MAX" -le 1 ] && [ $D -eq 3 ] && ok 6 "max running=$MAX, all done" || bad 6 "max=$MAX done=$D"

# 7
P7=; for i in 1 2 3 4 5 6 7 8; do (first $C submit "sleep 2" 10 >"$LOGS/r7.$i") & P7="$P7 $!"; done; wait $P7
IDS=$(cat "$LOGS"/r7.*); NIDS=$(echo "$IDS" | sort -u | grep -c .)
D=0
for ((t = 0; t < 25; t++)); do
    D=0; for x in $IDS; do [ "$(first $C status $x)" = "$x DONE 0" ] && D=$((D + 1)); done
    [ $D -eq 8 ] && break; sleep 1
done
[ "$NIDS" -eq 8 ] && [ $D -eq 8 ] && ok 7 "8 ids, 8 done" || bad 7 "ids=$NIDS done=$D"

# 8
(sleep 6 | nc 127.0.0.1 "$PORT" >/dev/null 2>&1) & NC=$!; sleep 0.3
T0=$(date +%s.%N); ID=$(timeout 3 $C submit "echo x" 10 | head -n1); T1=$(date +%s.%N)
kill $NC 2>/dev/null
[[ "$ID" =~ ^T[0-9]+-[0-9]+$ ]] && ok 8 "$ID in $(awk "BEGIN{printf \"%.2f\", $T1 - $T0}")s with a silent client" || bad 8 "no id"

# 9
S=$($C status T12-99999 2>/dev/null); RC=$?
[ "$(echo "$S" | head -n1)" = "T12-99999 UNKNOWN" ] && [ $RC -eq 2 ] && ok 9 "$S, exit $RC" || bad 9 "got '$S' exit $RC"

# 10
sleep 1
Z=$(ps -o pid,ppid,stat,comm --ppid "$WPID" | awk 'NR>1 && $3 ~ /Z/')
[ -z "$Z" ] && ok 10 "no zombies under worker" || bad 10 "$Z"

# 11
FS1=$(ls /proc/$SPID/fd | wc -l); FW1=$(ls /proc/$WPID/fd | wc -l)
for i in $(seq 100); do first $C submit "echo hi" 10 >/dev/null; done
LAST=$(first $C submit "echo hi" 10); wait_state "$LAST" "DONE 0" 30; sleep 0.5
FS2=$(ls /proc/$SPID/fd | wc -l); FW2=$(ls /proc/$WPID/fd | wc -l)
[ "$FS1" = "$FS2" ] && [ "$FW1" = "$FW2" ] && ok 11 "server $FS1=$FS2, worker $FW1=$FW2" ||
    bad 11 "server $FS1->$FS2, worker $FW1->$FW2"

# 12
ID=$(first $C submit "sleep 30" 60); sleep 1
kill -TERM $WPID; sleep 2
S=$(first $C status "$ID")
WGONE=1; kill -0 $WPID 2>/dev/null && WGONE=0
SLEEP_ALIVE=0; pgrep -xf "sleep 30" >/dev/null && SLEEP_ALIVE=1
kill -TERM $SPID; T0=$(date +%s.%N)
for ((i = 0; i < 40; i++)); do kill -0 $SPID 2>/dev/null || break; sleep 0.05; done
SGONE=1; kill -0 $SPID 2>/dev/null && SGONE=0
start_server
RESTART=0; grep -q "Address already in use" "$LOGS/server.log" || RESTART=1
kill -0 $SPID 2>/dev/null || RESTART=0
[ "$S" = "$ID KILLED SIGNAL 9" ] && [ $WGONE -eq 1 ] && [ $SLEEP_ALIVE -eq 0 ] && [ $SGONE -eq 1 ] && [ $RESTART -eq 1 ] &&
    ok 12 "$S; worker and server exited; new server up" ||
    bad 12 "status='$S' worker_gone=$WGONE sleep_alive=$SLEEP_ALIVE server_gone=$SGONE restart=$RESTART"
kill -TERM $SPID 2>/dev/null; wait $SPID 2>/dev/null

# 13
rm -f jobs.log
start_server; start_worker 1
A=$(first $C submit "echo a" 10); sleep 2
B=$(first $C submit "sleep 20" 20); C3=$(first $C submit "echo c" 10); sleep 1
kill -9 $SPID; kill -TERM $WPID; wait $SPID $WPID 2>/dev/null
start_server; start_worker 1
sleep 12
SA=$(first $C status "$A"); SB=$(first $C status "$B"); SC=$(first $C status "$C3")
echo "      after 12 s: $SA / $SB / $SC"
wait_state "$B" "DONE 0" 15; SB=$(first $C status "$B")
FA=$($C fetch "$A"); FC=$($C fetch "$C3")
D=$(first $C submit "echo d" 10)
NEW=1; for x in $A $B $C3; do [ "$x" = "$D" ] && NEW=0; done
[ "$SA" = "$A DONE 0" ] && [ "$SB" = "$B DONE 0" ] && [ "$SC" = "$C3 DONE 0" ] &&
   [ "$FA" = "a" ] && [ "$FC" = "c" ] && [ $NEW -eq 1 ] && [ -n "$D" ] &&
    ok 13 "$SA / $SB / $SC; fetch a,c; new id $D" ||
    bad 13 "got '$SA' / '$SB' / '$SC' fetch '$FA' '$FC' D='$D'"

echo
echo "passed $PASS, failed $FAIL (logs in $LOGS/)"
[ $FAIL -eq 0 ]

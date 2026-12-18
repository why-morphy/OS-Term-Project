#!/bin/bash
# Self-check script, Team 10.
# Runs rows 1-12 from Details 1 (5.4) and row 13 from Details 2.
# Run it from the repository root on Ubuntu:  bash tests/selfcheck.sh
# The server is started in a temporary directory, so its jobs.log and out/
# are created there and the ones in the repository are not deleted.

PORT=5000
ROOT=$(pwd)
C="$ROOT/client 127.0.0.1 $PORT"
LOGS=$ROOT/tests/logs
WORK=$(mktemp -d)

passed=0
failed=0
row_failed=0

# ---------- small helper functions ----------

start_row() {
    echo
    echo "--- Row $1: $2"
    row_failed=0
}

end_row() {
    if [ $row_failed -eq 0 ]; then
        echo "Row $1: PASS"
        passed=$((passed + 1))
    else
        echo "Row $1: FAIL"
        failed=$((failed + 1))
    fi
}

# expect "name" "expected value" "real value"
expect() {
    if [ "$2" == "$3" ]; then
        echo "  ok: $1 = $3"
    else
        echo "  WRONG: $1: expected '$2' but got '$3'"
        row_failed=1
    fi
}

# first line of status, this is what the assistant's script compares
status() {
    $C status $1 | head -n 1
}

# the server writes jobs.log and out/ into the directory it starts from,
# so we start it from the temporary directory
start_server() {
    cd $WORK
    $ROOT/server $PORT > $LOGS/server.log 2>&1 &
    SERVER_PID=$!
    cd $ROOT
    sleep 1
}

start_worker() {
    ./worker 127.0.0.1 $PORT 1 > $LOGS/worker.log 2>&1 &
    WORKER_PID=$!
    sleep 1
}

# kill everything when the script ends, also when it is stopped with Ctrl+C
cleanup() {
    kill $WORKER_PID 2>/dev/null
    kill $SERVER_PID 2>/dev/null
    rm -rf $WORK
}
trap cleanup EXIT

mkdir -p $LOGS

# ---------- Row 1: build and start ----------
start_row 1 "make, start server and worker"
make clean > /dev/null
make > $LOGS/make.log 2>&1
expect "make exit code" 0 $?
for prog in server worker client
do
    if [ -x ./$prog ]; then
        echo "  ok: $prog exists"
    else
        echo "  WRONG: $prog was not built"
        row_failed=1
    fi
done
if [ $row_failed -eq 1 ]; then
    echo "build failed, see $LOGS/make.log"
    exit 1
fi
start_server
start_worker
expect "server start line" "server: listening on port $PORT" "$(grep "listening" $LOGS/server.log)"
expect "worker start line" "worker: connected to 127.0.0.1:$PORT, K=1" "$(grep "connected" $LOGS/worker.log)"
end_row 1

# ---------- Row 2: echo hello ----------
start_row 2 "submit echo hello, status, fetch"
id=$($C submit "echo hello" 10)
expect "submit exit code" 0 $?
echo "  id is $id"
sleep 2
out=$($C status $id)
expect "status exit code" 0 $?
expect "status" "$id DONE 0" "$(echo "$out" | head -n 1)"
out=$($C fetch $id)
expect "fetch exit code" 0 $?
expect "fetch" "hello" "$out"
end_row 2

# ---------- Row 3: exit codes ----------
start_row 3 "exit 3 and ls /nonexistent"
id1=$($C submit "exit 3" 10)
expect "first submit exit code" 0 $?
id2=$($C submit "ls /nonexistent" 10)
expect "second submit exit code" 0 $?
sleep 2
expect "status of exit 3" "$id1 DONE 3" "$(status $id1)"
expect "status of ls" "$id2 DONE 2" "$(status $id2)"
out=$($C fetch $id2)
expect "fetch exit code" 0 $?
if echo "$out" | grep -q "No such file"; then
    echo "  ok: output contains No such file"
else
    echo "  WRONG: output does not contain No such file"
    row_failed=1
fi
end_row 3

# ---------- Row 4: timeout ----------
start_row 4 "sleep 100 with timeout 2"
id=$($C submit "sleep 100" 2)
expect "submit exit code" 0 $?
sleep 4
expect "status" "$id KILLED TIMEOUT" "$(status $id)"
expect "running sleep 100" 0 "$(pgrep -xfc "sleep 100")"
end_row 4

# ---------- Row 5: cancel ----------
start_row 5 "cancel a running job"
id=$($C submit "sleep 30" 60)
sleep 1
expect "status before" "$id RUNNING" "$(status $id)"
out=$($C cancel $id)
expect "cancel exit code" 0 $?
expect "cancel" "$id CANCELLED" "$(echo "$out" | head -n 1)"
expect "status after" "$id CANCELLED" "$(status $id)"
expect "running sleep 30" 0 "$(pgrep -xfc "sleep 30")"
# a finished job cannot be cancelled again, exit code must be 1
out=$($C cancel $id)
expect "second cancel exit code" 1 $?
expect "second cancel" "$id ALREADY FINISHED" "$out"
end_row 5

# ---------- Row 6: K = 1 ----------
start_row 6 "three sleep 3 jobs, only one at a time"
start=$(date +%s)
id1=$($C submit "sleep 3" 10)
id2=$($C submit "sleep 3" 10)
id3=$($C submit "sleep 3" 10)
max=0
all_done=no
while [ $(( $(date +%s) - start )) -le 12 ]
do
    n=$(pgrep -xfc "sleep 3")
    if [ $n -gt $max ]; then
        max=$n
    fi
    if [ "$(status $id1)" == "$id1 DONE 0" ] && [ "$(status $id2)" == "$id2 DONE 0" ] && [ "$(status $id3)" == "$id3 DONE 0" ]; then
        all_done=yes
        break
    fi
    sleep 0.5
done
expect "most jobs running at once" 1 $max
expect "all three DONE 0 in 12 s" yes $all_done
end_row 6

# ---------- Row 7: eight clients ----------
start_row 7 "eight clients at once"
bash tests/load8.sh 127.0.0.1 $PORT
expect "load8.sh exit code" 0 $?
end_row 7

# ---------- Row 8: silent client ----------
start_row 8 "silent client must not block a submit"
# Open a connection and send nothing. /dev/tcp is built into bash, so the
# test does not depend on nc being installed. File descriptor 3 is the socket.
{ exec 3<>/dev/tcp/127.0.0.1/$PORT; } 2>/dev/null
if [ $? -eq 0 ]; then
    echo "  ok: silent connection is open"
else
    echo "  WRONG: could not open the silent connection"
    row_failed=1
fi
sleep 1
start=$(date +%s)
id=$($C submit "echo x" 10)
expect "submit exit code" 0 $?
end=$(date +%s)
echo "  id is $id, it took $((end - start)) seconds"
if [ -n "$id" ] && [ $((end - start)) -le 2 ]; then
    echo "  ok: got the id within 2 s"
else
    echo "  WRONG: no id within 2 s"
    row_failed=1
fi
# close the silent connection
exec 3<&- 2>/dev/null
end_row 8

# ---------- Row 9: unknown id ----------
start_row 9 "status of unknown id"
out=$($C status T10-99999)
expect "exit code" 2 $?
expect "output" "T10-99999 UNKNOWN" "$out"
end_row 9

# ---------- Row 10: zombies ----------
start_row 10 "no zombies under the worker"
# give the worker a moment to reap the last job
sleep 1
ps -o pid,ppid,stat,comm --ppid $WORKER_PID
expect "zombie count" 0 "$(ps -o stat --ppid $WORKER_PID | grep -c Z)"
end_row 10

# ---------- Row 11: file descriptors ----------
start_row 11 "no fd leak after 100 jobs"
bash tests/hygiene.sh $SERVER_PID $WORKER_PID
expect "hygiene.sh exit code" 0 $?
end_row 11

# ---------- Row 12: SIGTERM ----------
start_row 12 "SIGTERM to worker and server"
id=$($C submit "sleep 30" 60)
sleep 1
kill -TERM $WORKER_PID
sleep 2
expect "status" "$id KILLED SIGNAL 9" "$(status $id)"
expect "running sleep 30" 0 "$(pgrep -xfc "sleep 30")"
if kill -0 $WORKER_PID 2>/dev/null; then
    echo "  WRONG: worker is still running after 2 s"
    row_failed=1
else
    echo "  ok: worker exited"
fi
expect "zombie sleep processes" 0 "$(ps -eo stat,comm | grep sleep | grep -c Z)"

kill -TERM $SERVER_PID
sleep 2
if kill -0 $SERVER_PID 2>/dev/null; then
    echo "  WRONG: server is still running after 2 s"
    row_failed=1
else
    echo "  ok: server exited"
fi
# start a new server on the same port right away
start_server
expect "new server start line" "server: listening on port $PORT" "$(grep listening $LOGS/server.log)"
expect "Address already in use errors" 0 "$(grep -c "Address already in use" $LOGS/server.log)"
end_row 12

# ---------- Row 13: kill -9 and recovery ----------
start_row 13 "server killed with kill -9, no job is lost"
kill -TERM $SERVER_PID
sleep 1
rm -f $WORK/jobs.log
start_server
start_worker
A=$($C submit "echo a" 10)
sleep 2
B=$($C submit "sleep 4" 20)
Cid=$($C submit "echo c" 10)
sleep 1
kill -9 $SERVER_PID
kill -TERM $WORKER_PID
wait $SERVER_PID $WORKER_PID 2>/dev/null
start_server
start_worker
sleep 12
expect "A status" "$A DONE 0" "$(status $A)"
expect "B status" "$B DONE 0" "$(status $B)"
expect "C status" "$Cid DONE 0" "$(status $Cid)"
out=$($C fetch $A)
expect "A fetch exit code" 0 $?
expect "A fetch" "a" "$out"
out=$($C fetch $Cid)
expect "C fetch exit code" 0 $?
expect "C fetch" "c" "$out"
D=$($C submit "echo d" 10)
expect "D submit exit code" 0 $?
echo "  A=$A B=$B C=$Cid D=$D"
if [ -n "$D" ] && [ "$D" != "$A" ] && [ "$D" != "$B" ] && [ "$D" != "$Cid" ]; then
    echo "  ok: D is a new id"
else
    echo "  WRONG: D is empty or repeats an old id"
    row_failed=1
fi
end_row 13

# ---------- result ----------
echo
echo "passed: $passed   failed: $failed"
if [ $failed -ne 0 ]; then
    exit 1
fi

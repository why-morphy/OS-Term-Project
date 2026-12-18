#!/bin/bash
# Rows 10 and 11: zombie check and file descriptor leak check.
# usage: bash tests/hygiene.sh <server pid> <worker pid>
# example: bash tests/hygiene.sh $(pgrep -x server) $(pgrep -x worker)

SERVER_PID=$1
WORKER_PID=$2
C="./client 127.0.0.1 ${PORT:-5000}"

if [ -z "$SERVER_PID" ] || [ -z "$WORKER_PID" ]; then
    echo "usage: bash tests/hygiene.sh <server pid> <worker pid>"
    exit 1
fi

# both processes must really exist, otherwise the counts mean nothing
if [ ! -d /proc/$SERVER_PID ]; then
    echo "FAIL: no process with server pid $SERVER_PID"
    exit 1
fi
if [ ! -d /proc/$WORKER_PID ]; then
    echo "FAIL: no process with worker pid $WORKER_PID"
    exit 1
fi

result=0

# how many files are open before
server_before=$(ls /proc/$SERVER_PID/fd | wc -l)
worker_before=$(ls /proc/$WORKER_PID/fd | wc -l)

# run 100 jobs and remember their ids
ids=""
submit_errors=0
for i in $(seq 1 100)
do
    last=$($C submit "echo hi" 10)
    if [ $? -ne 0 ] || [ -z "$last" ]; then
        submit_errors=$((submit_errors + 1))
    else
        ids="$ids $last"
    fi
done
if [ $submit_errors -ne 0 ]; then
    echo "FAIL: $submit_errors of 100 submits did not work"
    exit 1
fi

# wait for the last job to finish (30 seconds max)
for i in $(seq 1 60)
do
    st=$($C status $last | head -n 1)
    if [ "$st" == "$last DONE 0" ]; then
        break
    fi
    sleep 0.5
done
sleep 1

# every job must be DONE 0 now
not_done=0
for id in $ids
do
    st=$($C status $id | head -n 1)
    if [ "$st" != "$id DONE 0" ]; then
        not_done=$((not_done + 1))
    fi
done
if [ $not_done -ne 0 ]; then
    echo "FAIL: $not_done jobs are not DONE 0"
    result=1
else
    echo "all submitted jobs are DONE 0"
fi

# how many files are open after
server_after=$(ls /proc/$SERVER_PID/fd | wc -l)
worker_after=$(ls /proc/$WORKER_PID/fd | wc -l)

echo "server fds: before $server_before, after $server_after"
echo "worker fds: before $worker_before, after $worker_after"

if [ $server_before -ne $server_after ]; then
    echo "FAIL: server leaks file descriptors"
    ls -l /proc/$SERVER_PID/fd
    result=1
fi
if [ $worker_before -ne $worker_after ]; then
    echo "FAIL: worker leaks file descriptors"
    ls -l /proc/$WORKER_PID/fd
    result=1
fi

# zombies: children of the worker with state Z
ps -o pid,ppid,stat,comm --ppid $WORKER_PID
zombies=$(ps -o stat --ppid $WORKER_PID | grep -c Z)
if [ $zombies -ne 0 ]; then
    echo "FAIL: $zombies zombie processes"
    result=1
else
    echo "no zombies"
fi

exit $result

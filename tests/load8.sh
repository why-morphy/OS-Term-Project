#!/bin/bash
# Row 7: starts 8 clients at the same time, each one submits "sleep 2" 10.
# The server and the worker must be running already.
# usage: bash tests/load8.sh [host] [port]

HOST=${1:-127.0.0.1}
PORT=${2:-5000}
C="./client $HOST $PORT"

rm -f /tmp/load8_ids.txt
start=$(date +%s)

# & puts every client in the background so they all run together
for i in 1 2 3 4 5 6 7 8
do
    $C submit "sleep 2" 10 >> /tmp/load8_ids.txt &
done
wait

end=$(date +%s)
count=$(sort -u /tmp/load8_ids.txt | wc -l)
echo "got $count different ids in $((end - start)) seconds:"
cat /tmp/load8_ids.txt

result=0
if [ $count -ne 8 ]; then
    echo "FAIL: expected 8 different ids"
    result=1
fi
if [ $((end - start)) -gt 2 ]; then
    echo "FAIL: ids took more than 2 seconds"
    result=1
fi

# check every half second until all 8 are DONE 0 (25 seconds max)
while true
do
    done_count=0
    for id in $(cat /tmp/load8_ids.txt)
    do
        st=$($C status $id | head -n 1)
        if [ "$st" == "$id DONE 0" ]; then
            done_count=$((done_count + 1))
        fi
    done
    now=$(date +%s)
    if [ $done_count -eq 8 ]; then
        echo "all 8 jobs DONE 0 after $((now - start)) seconds"
        break
    fi
    if [ $((now - start)) -gt 25 ]; then
        echo "FAIL: only $done_count jobs DONE 0 after 25 seconds"
        result=1
        break
    fi
    sleep 0.5
done

rm -f /tmp/load8_ids.txt
exit $result

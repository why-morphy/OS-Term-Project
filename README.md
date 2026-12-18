# OS Term Project — Team 10

SOC 3010 Operating Systems · Fall 2026 · Inha University in Tashkent

Team leader — Viktoriya Mavlani

The project runs shell commands on workers connected to a server over TCP. Users can submit jobs, check their status, cancel them and retrieve their output.

## Team responsibilities

| Area | Owner | Work |
| --- | --- | --- |
| Protocol and client | Viktoriya Mavlani | TCP protocol, client commands and error handling |
| Server | Najmiddinov Nurmuhammad | TCP connections, request handling and worker dispatch |
| Scheduler and policy | Omonullayeva Hilolaxon | Priority, aging and tie breaking |
| Worker and limits | Askar Maksutov | Process execution, output capture, timeouts and cleanup |
| Durability and recovery | Dadoyeva Sarvinoz | Job table, output files, journal and restart recovery |
| Operations | Mamatqulov Sarvar | Makefile, build checks and repository maintenance |
| Testing and load | Mamatqulov Sarvar | Automated tests, eight clients, descriptor and zombie checks |
| Report | Viktoriya Mavlani and Mamatqulov Sarvar | Project report, diagram and interpretation of test results |

Viktoriya Mavlani coordinates the team and merges branches. Mamatqulov Sarvar handles operations. Viktoriya Mavlani and Mamatqulov Sarvar write the report together.

## Build

On Ubuntu 22.04 or 24.04 with `build-essential`, run these commands from the repository root.

```sh
make clean
make
```

## Run on two machines

Use a trusted private network. The worker runs submitted shell commands, so keep the server port off the public internet.

1. On machine A, start the server in its own terminal.

   ```sh
   ./server 5000
   ```

2. On machine B, replace the example address with machine A's reachable IP address from `ip a`. The last argument allows one running job at a time.

   ```sh
   ./worker 192.168.1.10 5000 1
   ```

3. In a second terminal on machine A, submit a job with a 10-second timeout and priority 3. Replace the example IDs with the IDs printed by your client. Fetch after the job finishes.

   ```sh
   ./client 127.0.0.1 5000 submit "echo hello" 10 3
   ./client 127.0.0.1 5000 status T10-1
   ./client 127.0.0.1 5000 fetch T10-1
   ./client 127.0.0.1 5000 submit "sleep 30" 60
   ./client 127.0.0.1 5000 cancel T10-2
   ```

Restart the server in the same directory to recover jobs from `jobs.log` and results from `out/`. The server requeues jobs that were running at the time of a crash. A command with side effects may therefore run twice.

## Layout


| Path | What it is |
| --- | --- |
| `src/client.c`, `src/client_net.h` | the client |
| `src/server.c` | connections, the four client requests, dispatch to workers |
| `src/scheduler.c`, `src/scheduler.h` | the scheduling policy: priority with aging |
| `src/durability.c`, `src/durability.h` | job table, journal, recovery, output files |
| `src/journal.h` | the given header, unchanged |
| `src/worker.c`, `src/jobs.c`, `src/jobs.h` | the worker: fork, exec, timeout, reaping |
| `src/protocol.h`, `PROTOCOL.md` | message names and the wire format |
| `tests/` | scheduler test, self-check, load and hygiene scripts |

## Tests

Run them from the repository root on Ubuntu, after `make`. Stop any server on port 5000 before running `make test`.

| Command | What it does |
| --- | --- |
| `make test` or `bash tests/selfcheck.sh` | Runs rows 1-12 of Details 1 §5.4 and row 13 of Details 2. It starts and stops its own server and worker on port 5000. The server runs in a temporary directory, so `jobs.log` and `out/` of the repository are not touched. |
| `bash tests/load8.sh [host] [port]` | Eight clients at once against a running server: eight different ids within 2 s, all `DONE 0` within 25 s. |
| `bash tests/hygiene.sh <server pid> <worker pid>` | Counts `/proc/<pid>/fd` of both before and after 100 `echo hi` jobs and checks for zombies. |

Logs of the last run are in `tests/logs/`.

### Check the scheduler

```sh
gcc -Wall -Wextra -Isrc src/scheduler.c tests/scheduler_test.c -o /tmp/scheduler_test
/tmp/scheduler_test
```

The expected order is B, D, A, C. To reproduce the aging trace in [report.pdf](report.pdf), start a fresh server on port 5011 in an empty working directory. Leave the worker disconnected. Run the following from the project root on machine A.

```sh
./client 127.0.0.1 5011 submit "echo oldest" 10 0
sleep 11
./client 127.0.0.1 5011 submit "echo urgent" 10 8
./client 127.0.0.1 5011 submit "echo newer" 10 2
```

Immediately start a worker with one slot on port 5011. The server log should show urgent, oldest, then newer. The first job gains two priority points while waiting and wins the tie with the third job.

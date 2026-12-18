# OS Term Project — Team 10

SOC 3010 Operating Systems · Fall 2026 · Inha University in Tashkent

Team leader — Viktoriya Mavlani

The project runs shell commands on workers connected to a server over TCP. Users can submit jobs, check their status, cancel them and retrieve their output.

## Component ownership

| Component | Owner | Responsibilities |
| --- | --- | --- |
| Protocol and client | Viktoriya Mavlani | Message formats, TCP communication, client commands and error handling |
| Scheduler and policy | Omonullayeva Hilolaxon | Job queue, scheduling policy, dispatch and scheduling trace |
| Worker and limits | Askar Maksutov | Process execution, output capture, timeouts, exit status and child cleanup |
| Durability and recovery | Dadoyeva Sarvinoz | Job states, cancellation, worker disconnection, journal and restart recovery |
| Operations and report | Mamatqulov Sarvar | Makefile, repository history, report, automated checks and load testing |

## Team coordination

Viktoriya Mavlani coordinates the team and merges branches. Mamatqulov Sarvar and Viktoriya Mavlani prepare the report together. As a five-member team, we include testing and load checks under Operations and report.#OS Term Project


## Build

Ubuntu 22.04 or 24.04 with `build-essential`, nothing else.

```sh
make          # builds ./server ./worker ./client in the repository root
make clean    # removes them
```

## Run

```sh
./server 5000                      # prints: server: listening on port 5000
./worker <server-host> 5000 [K]    # prints: worker: connected to <host>:5000, K=<K>
./client <server-host> 5000 submit "echo hello" 10 [priority]
./client <server-host> 5000 status T10-1
./client <server-host> 5000 cancel T10-1
./client <server-host> 5000 fetch  T10-1
```

The server keeps its journal in `jobs.log` and job output in `out/`, both in
the directory it was started from. Neither is in the repository.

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
| `tests/` | self-check, load and hygiene scripts |

## Tests

Run them from the repository root on Ubuntu, after `make`.

| Command | What it does |
| --- | --- |
| `make test` or `bash tests/selfcheck.sh` | Runs rows 1-12 of Details 1 §5.4 and row 13 of Details 2. It starts and stops its own server and worker on port 5000. The server runs in a temporary directory, so `jobs.log` and `out/` of the repository are not touched. |
| `bash tests/load8.sh [host] [port]` | Eight clients at once against a running server: eight different ids within 2 s, all `DONE 0` within 25 s. |
| `bash tests/hygiene.sh <server pid> <worker pid>` | Counts `/proc/<pid>/fd` of both before and after 100 `echo hi` jobs and checks for zombies. |

Logs of the last run are in `tests/logs/`.

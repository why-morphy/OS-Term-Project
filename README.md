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

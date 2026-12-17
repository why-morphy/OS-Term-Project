# SOC3010 protocol proposal v1

Confirm with server, job table and worker owners before merging. The CLI follows Details 1 §§5.2–5.3. TCP uses one shared listening port. Each control line ends with LF, at most 8192 bytes before LF, no CR or NUL. Tokens are case sensitive, separated by one ASCII space. Numbers are decimal. Read to LF in a loop, retain any bytes after LF. Loop on partial writes. Drop incomplete lines on disconnect without executing them. Never retry a submit automatically. Server must validate all fields independently.

## Client opens one connection per request

| Client to server | Server to client |
|---|---|
| SUBMIT seconds priority command | Tteam-sequence |
| STATUS id | id state |
| CANCEL id | id CANCELLED or id ALREADY FINISHED |
| FETCH id | DATA n followed after LF by exactly n raw bytes, or id NOT FINISHED |
| Any of the last three with an unknown id | id UNKNOWN |
| Invalid request or internal failure | ERROR BAD_REQUEST or ERROR INTERNAL |

Timeout 1..2147483647 seconds, priority 0..9 (default 0). Command is the entire nonempty remainder after the third space. Preserve spaces and shell syntax. Example request “SUBMIT 10 0 echo hello” → “T12-7”. Server assigns IDs such as T12-7, journals before replying and continues numbering across restarts. States are QUEUED, RUNNING, DONE code, KILLED TIMEOUT, KILLED SIGNAL number, CANCELLED. Completed jobs retain their state on cancellation. For running cancellation, coordinate STOP and final confirmation before declaring cancellation.

DATA 3 followed by LF and abc returns exactly abc. No trailing separator. DATA 0 followed by LF means empty output. Use the same buffered reader throughout.

Normal stdout and exit 0. ALREADY FINISHED uses stdout and 1. NOT FINISHED uses stderr and 1. UNKNOWN uses stdout and 2. Connection failure prints “client: cannot connect to host:port” on stderr and exits 3. Local choices for unspecified cases are exit 3 for invalid arguments, protocol or I/O errors, ERROR lines copied to stderr, 5 seconds socket inactivity per operation. Fetch stages data in a temporary file and needs free disk space.

## Persistent worker connection

| Direction and line | Meaning and reply |
|---|---|
| W → S WORKER K | Positive capacity. S replies READY or ERROR BAD_REQUEST and closes on error. |
| S → W READY | Registration accepted. Wait for RUN. |
| S → W RUN id seconds priority command | Occupies one slot. Preserve command remainder after fourth space. W sends CHUNK lines then RESULT. |
| S → W STOP id | Cancel this active job. W stops and reaps it, then sends RESULT id CANCELLED. Ignore a late STOP after RESULT. |
| W → S CHUNK id hex | Append decoded bytes to this job’s output, no reply. |
| W → S RESULT id terminal-state | Release slot, persist output and final state, no reply. |

Use 1..2048 bytes per chunk, two lowercase hex digits per byte, no spaces. Zero chunks allowed. Capture stdout and stderr. Serialize whole lines on each connection, allow interleaving between distinct IDs. Terminal states are DONE code, KILLED TIMEOUT, KILLED SIGNAL number or CANCELLED. On worker SIGTERM report KILLED SIGNAL 9 for stopped jobs. Accept results only from the assigned connection. Discard partial output before starting a new attempt. Server recovery requeues unfinished running jobs and preserves completed results. Reject malformed worker messages with ERROR BAD_REQUEST and close. Use only on a trusted isolated lab network. This protocol provides no authentication or encryption.

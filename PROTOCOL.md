# Communication Protocol — Team 10

## 1. General Rules

- All programs communicate using TCP sockets.
- Each control message ends with \n.
- Message fields are separated by spaces.
- Message names are case-sensitive.
- The command is always the last field.
- Maximum control line length is 8192 bytes, excluding \n.
- Job ID format is T10-<number>, for example T10-1.
- Timeout is specified in seconds and must be at least 1.
- Priority ranges from 0 to 9. The default priority is 0.
- The client uses one connection per request.
- The worker maintains a persistent connection with the server.
- Messages must be read and written in a loop.
- Incomplete messages are discarded if the connection closes.

## 2. Client and Server Communication

| Client Request | Server Response |
|---|---|
| SUBMIT <timeout> <priority> <command> | <id> |
| STATUS <id> | <id> <state> |
| CANCEL <id> | <id> CANCELLED |
| FETCH <id> | DATA <length> followed by output |

The server generates a unique job ID for each submitted job.
The job is written to the journal before its ID is returned.
Job IDs are never reused, including after a server restart.

The command may contain spaces and must be preserved as a
single string.

## 3. Job States

| State | Description |
|---|---|
| QUEUED | Waiting for an available worker |
| RUNNING | Currently executing |
| DONE <exit_code> | Execution finished |
| KILLED TIMEOUT | Execution exceeded the timeout |
| KILLED SIGNAL <number> | Process terminated by a signal |
| CANCELLED | Job cancelled by the user |

## 4. Server and Worker Communication

| Sender | Message | Response |
|---|---|---|
| Worker | WORKER <K> | READY |
| Server | READY | None |
| Server | RUN <id> <timeout> <priority> <command> | Output chunks and final result |
| Server | STOP <id> | RESULT <id> CANCELLED |
| Worker | CHUNK <id> <hex_data> | None |
| Worker | RESULT <id> <state> | None |

K is the maximum number of jobs the worker can execute
at the same time. The default value is 1.

The worker connects to the server and sends its capacity.
The server confirms registration with READY.

The server sends RUN when assigning a job to a worker.
The worker executes the command using /bin/sh -c.

## 5. Worker Output and Results

The worker captures both stdout and stderr.

Output is encoded in hexadecimal and sent in chunks of
up to 2048 original bytes. Each byte is represented by
two hexadecimal characters.

Each chunk includes the job ID so that output from
different jobs can be identified.

The server decodes the output and stores it in a separate
file for each job inside the out/ directory.

The worker sends all output chunks before sending the
final result. If the output is empty, no chunks are sent.

Possible final results:

- RESULT <id> DONE <exit_code>
- RESULT <id> KILLED TIMEOUT
- RESULT <id> KILLED SIGNAL <number>
- RESULT <id> CANCELLED

## 6. Job Cancellation

If the job is queued, the server removes it from the queue
and changes its state to CANCELLED.

If the job is running, the server sends STOP <id> to the
assigned worker. The worker terminates the process, collects
its exit status and reports the result.

If the job has already finished, the server returns
<id> ALREADY FINISHED.

## 7. Fetch Response

The fetch response uses a length prefix because the output
may contain multiple lines or may end without a newline.

The server sends DATA <length>\n followed by exactly
the specified number of bytes.

The client prints the output byte for byte without adding
any extra characters.

An empty output is represented by DATA 0\n.

Example:

DATA 6\nhello\n

The output contains six bytes, including the newline.

## 8. Error Handling

| Condition | Response |
|---|---|
| Unknown job ID | <id> UNKNOWN |
| Cancelling a finished job | <id> ALREADY FINISHED |
| Fetching an unfinished job | <id> NOT FINISHED |
| Invalid request | ERROR BAD_REQUEST |
| Internal server error | ERROR INTERNAL |

If the client cannot connect to the server, it prints
the following message to stderr:

client: cannot connect to <host>:<port>

## 9. Client Exit Codes
| Condition | Output | Exit Code |
|---|---|---|
| Successful request | stdout | 0 |
| Already finished | stdout | 1 |
| Not finished | stderr | 1 |
| Unknown job ID | stdout | 2 |
| Connection failure | stderr | 3 |
| Invalid arguments or protocol error | stderr if applicable | 3 |
| Incomplete communication | No partial output | 3 |

The client exit code is independent of the job exit code.

## 10. Communication Example

### Worker registration

Worker to Server:

WORKER 1

Server to Worker:

READY

### Job submission

Client to Server:

SUBMIT 10 0 echo hello

Server to Client:

T10-1

### Job execution

Server to Worker:

RUN T10-1 10 0 echo hello

Worker to Server:

CHUNK T10-1 68656c6c6f0a
RESULT T10-1 DONE 0

### Status request

Client to Server:

STATUS T10-1

Server to Client:

T10-1 DONE 0

### Fetch request

Client to Server:

FETCH T10-1

Server to Client:

DATA 6\nhello\n

Client output:

hello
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
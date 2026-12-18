/*
 * server.c - Team 10 job runner server
 *
 *   ./server <port>
 *
 * How it works:
 *   - main() reads jobs.log (journal) to rebuild the job table,
 *     then accepts connections in a loop.
 *   - Every connection gets its own thread, so a slow or silent client
 *     never blocks the others.
 *   - The first line a connection sends tells us who it is:
 *       "WORKER <K>"                       -> a worker, stays connected
 *       "SUBMIT/STATUS/CANCEL/FETCH ..."   -> a client, one answer, then close
 *   - All shared data is protected by ONE mutex: lock.
 *
 * Rule from Details 2: write first, then answer.
 *   Every change of a job goes through durability_submit() or
 *   durability_set_state(). They write the line to jobs.log (with fsync)
 *   and only then change the table. Only after that we answer.
 *
 * Scheduling: priority with aging (scheduler.c).
 *   dispatch() is called every time something changes (new job, job
 *   finished, worker connected). If a worker has a free slot, it asks
 *   scheduler_select_next() which QUEUED job goes next.
 */

#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <poll.h>
#include <pthread.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>

#include "durability.h"
#include "journal.h"
#include "protocol.h"
#include "scheduler.h"

#define MAX_WORKERS 16
#define MSG_SIZE (LINE_LIMIT + 2)

/* ---------------- shared data (always use it under lock) ---------------- */

pthread_mutex_t lock = PTHREAD_MUTEX_INITIALIZER;

DurabilityStore store;          /* job table + journal (durability.c) */

struct worker_info {
    int used;                   /* 1 = this slot holds a connected worker */
    int fd;                     /* socket to the worker */
    int k;                      /* max jobs at once */
    int running;                /* jobs sent and not finished yet */
    int number;                 /* worker number, only for printing */
};
struct worker_info workers[MAX_WORKERS];
int worker_count = 0;

/* Extra information per job, only in memory. Index = index in store.jobs. */
int job_worker[DURABILITY_MAX_JOBS];      /* which worker runs it, -1 = none */
int job_cancel[DURABILITY_MAX_JOBS];      /* 1 = cancel was asked while RUNNING */
time_t job_queued_at[DURABILITY_MAX_JOBS];/* when it entered the queue (aging) */

volatile sig_atomic_t stop_server = 0;    /* set by the SIGTERM handler */

/* ---------------- small helpers ---------------- */

void on_sigterm(int sig)
{
    (void)sig;
    stop_server = 1;
}

/* One write may send only part of the message, so we loop. */
int send_all(int fd, const char *buf, int size)
{
    int sent = 0;
    while (sent < size) {
        int n = write(fd, buf + sent, size - sent);
        if (n == -1 && errno == EINTR)
            continue;
        if (n <= 0)
            return -1;
        sent += n;
    }
    return 0;
}

int send_line(int fd, const char *text)
{
    return send_all(fd, text, strlen(text));
}

/* Read one line, byte by byte, until '\n' (same idea as client_net.h).
 * Returns the length, or -1 if the connection closed or the line is too long. */
int read_line(int fd, char *buf, int size)
{
    int n = 0;
    char c;
    while (n < size - 1) {
        int count = read(fd, &c, 1);
        if (count == -1 && errno == EINTR)
            continue;
        if (count <= 0)
            return -1;
        if (c == '\n') {
            if (n > 0 && buf[n - 1] == '\r')
                n--;
            buf[n] = '\0';
            return n;
        }
        buf[n++] = c;
    }
    return -1;
}

/* Position of a job in the table (same index for job_worker[] etc.) */
int job_index(JobRecord *job)
{
    return job - store.jobs;
}

int is_finished(JobRecord *job)
{
    return job->state == JOB_DONE || job->state == JOB_KILLED_TIMEOUT ||
           job->state == JOB_KILLED_SIGNAL || job->state == JOB_CANCELLED;
}

/* ---------------- scheduling (call with lock held) ---------------- */

/* First connected worker that has a free slot, or -1. */
int free_worker(void)
{
    for (int w = 0; w < MAX_WORKERS; w++)
        if (workers[w].used && workers[w].running < workers[w].k)
            return w;
    return -1;
}

/* Ask the scheduler for the best QUEUED job. Returns its index, or -1. */
SchedulerJob sched_list[DURABILITY_MAX_JOBS];
int sched_index[DURABILITY_MAX_JOBS];

int next_job(time_t now)
{
    int count = 0;

    /* copy all QUEUED jobs into the scheduler's format */
    for (int i = 0; i < DURABILITY_MAX_JOBS; i++) {
        JobRecord *job = &store.jobs[i];
        if (!job->used || job->state != JOB_QUEUED)
            continue;
        strcpy(sched_list[count].id, job->id);
        sched_list[count].priority = job->priority;
        sched_list[count].submit_time = job_queued_at[i];
        sched_list[count].state = SCHED_QUEUED;
        sched_index[count] = i;
        count++;
    }

    int best = scheduler_select_next(sched_list, count, now);
    if (best < 0)
        return -1;
    return sched_index[best];
}

/* While some worker has a free slot and some job is QUEUED: send it. */
void dispatch(void)
{
    char msg[MSG_SIZE];

    while (1) {
        int w = free_worker();
        if (w < 0)
            return;
        time_t now = time(NULL);
        int i = next_job(now);
        if (i < 0)
            return;
        JobRecord *job = &store.jobs[i];

        /* for the trace: the priority the scheduler used */
        SchedulerJob tmp;
        tmp.priority = job->priority;
        tmp.submit_time = job_queued_at[i];
        int effective = scheduler_effective_priority(&tmp, now);

        /* write first: RUNNING is in the journal before RUN is sent */
        if (durability_set_state(&store, job->id, "RUNNING") != 0) {
            printf("server: cannot write jobs.log\n");
            return;
        }
        durability_output_begin(job->id);   /* empty out/<id>.out */
        job_worker[i] = w;
        job_cancel[i] = 0;
        workers[w].running++;

        snprintf(msg, sizeof msg, "RUN %s %d %d %s\n",
                 job->id, job->timeout, job->priority, job->command);
        if (send_line(workers[w].fd, msg) != 0) {
            /* worker is broken; its thread will notice and requeue the job */
            shutdown(workers[w].fd, SHUT_RDWR);
            workers[w].k = 0;               /* give it no more jobs */
            continue;
        }
        printf("server: job %s sent to worker %d (priority %d, effective %d, waited %lds)\n",
               job->id, workers[w].number, job->priority, effective,
               (long)(now - job_queued_at[i]));
    }
}

/* ---------------- client requests ---------------- */

void client_submit(int fd, char *line)
{
    int timeout, priority, pos = 0;
    char id[DURABILITY_ID_SIZE];
    char answer[MSG_SIZE];

    /* "SUBMIT <timeout> <priority> <command>" ; %n = where the command starts */
    if (sscanf(line, "SUBMIT %d %d %n", &timeout, &priority, &pos) != 2 ||
        pos == 0 || line[pos] == '\0' ||
        timeout < 1 || priority < 0 || priority > 9) {
        send_line(fd, "ERROR BAD_REQUEST\n");
        return;
    }
    char *command = line + pos;

    pthread_mutex_lock(&lock);
    /* durability_submit writes the SUBMIT line to jobs.log (fsync) first */
    int ok = durability_submit(&store, timeout, priority, command, id, sizeof id);
    if (ok == 0) {
        int i = job_index(durability_find(&store, id));
        job_worker[i] = -1;
        job_cancel[i] = 0;
        job_queued_at[i] = time(NULL);
        printf("server: job %s accepted: %s\n", id, command);
        dispatch();
    }
    pthread_mutex_unlock(&lock);

    /* answer last: the id is sent only after the line is on the disk */
    if (ok == 0) {
        snprintf(answer, sizeof answer, "%s\n", id);
        send_line(fd, answer);
    } else {
        send_line(fd, "ERROR INTERNAL\n");
    }
}

void client_status(int fd, char *id)
{
    char state[DURABILITY_STATE_SIZE];
    char answer[MSG_SIZE];

    pthread_mutex_lock(&lock);
    JobRecord *job = durability_find(&store, id);
    if (job == NULL)
        strcpy(state, "UNKNOWN");
    else
        durability_format_state(job, state, sizeof state);
    pthread_mutex_unlock(&lock);

    snprintf(answer, sizeof answer, "%s %s\n", id, state);
    send_line(fd, answer);
}

void client_cancel(int fd, char *id)
{
    char answer[MSG_SIZE];
    char msg[MSG_SIZE];
    const char *result;

    pthread_mutex_lock(&lock);
    JobRecord *job = durability_find(&store, id);

    if (job == NULL) {
        result = "UNKNOWN";
    } else if (job->state == JOB_QUEUED) {
        /* not running yet: just mark it CANCELLED (written to the journal) */
        durability_cancel_queued(&store, id);
        printf("server: job %s cancelled (was queued)\n", id);
        result = "CANCELLED";
    } else if (job->state == JOB_RUNNING) {
        /* running: only the worker can kill it, so we send STOP */
        int i = job_index(job);
        int w = job_worker[i];
        job_cancel[i] = 1;
        if (w >= 0) {
            snprintf(msg, sizeof msg, "STOP %s\n", id);
            send_line(workers[w].fd, msg);
            printf("server: job %s cancel, STOP sent to worker %d\n", id, workers[w].number);
        }

        /* wait (max 3 s) until the worker reports the result,
         * so a status right after this already says CANCELLED */
        for (int t = 0; t < 300 && job->state == JOB_RUNNING; t++) {
            pthread_mutex_unlock(&lock);
            usleep(10000);                       /* 10 ms */
            pthread_mutex_lock(&lock);
        }
        if (job->state == JOB_RUNNING) {
            /* worker did not answer: record CANCELLED ourselves */
            durability_output_finish(id);
            durability_set_final_state(&store, id, "CANCELLED");
        }
        if (job->state == JOB_CANCELLED)
            result = "CANCELLED";
        else
            result = "ALREADY FINISHED";         /* it ended before the STOP */
    } else {
        result = "ALREADY FINISHED";
    }
    pthread_mutex_unlock(&lock);

    snprintf(answer, sizeof answer, "%s %s\n", id, result);
    send_line(fd, answer);
}

void client_fetch(int fd, char *id)
{
    char answer[MSG_SIZE];
    char path[128];
    char buf[4096];
    int known, finished;

    pthread_mutex_lock(&lock);
    JobRecord *job = durability_find(&store, id);
    known = (job != NULL);
    finished = known && is_finished(job);
    pthread_mutex_unlock(&lock);

    if (!known) {
        snprintf(answer, sizeof answer, "%s UNKNOWN\n", id);
        send_line(fd, answer);
        return;
    }
    if (!finished) {
        snprintf(answer, sizeof answer, "%s NOT FINISHED\n", id);
        send_line(fd, answer);
        return;
    }

    /* the output is in out/<id>.out; send "DATA <length>\n" then the bytes */
    durability_output_path(id, path, sizeof path);
    int file = open(path, O_RDONLY);
    if (file < 0) {
        send_line(fd, "DATA 0\n");               /* job never ran */
        return;
    }
    struct stat st;
    fstat(file, &st);
    snprintf(answer, sizeof answer, "DATA %ld\n", (long)st.st_size);
    send_line(fd, answer);

    long left = st.st_size;
    while (left > 0) {
        int n = read(file, buf, sizeof buf);
        if (n <= 0 || send_all(fd, buf, n) != 0)
            break;
        left -= n;
    }
    close(file);
}

void handle_client(int fd, char *line)
{
    char verb[16], id[DURABILITY_ID_SIZE], extra[2];

    if (strncmp(line, "SUBMIT ", 7) == 0) {
        client_submit(fd, line);
        return;
    }
    /* STATUS, CANCEL, FETCH: exactly one word after the verb */
    if (sscanf(line, "%15s %31s %1s", verb, id, extra) != 2) {
        send_line(fd, "ERROR BAD_REQUEST\n");
        return;
    }
    if (strcmp(verb, "STATUS") == 0)
        client_status(fd, id);
    else if (strcmp(verb, "CANCEL") == 0)
        client_cancel(fd, id);
    else if (strcmp(verb, "FETCH") == 0)
        client_fetch(fd, id);
    else
        send_line(fd, "ERROR BAD_REQUEST\n");
}

/* ---------------- workers ---------------- */

int hex_digit(char c)
{
    if (c >= '0' && c <= '9') return c - '0';
    if (c >= 'a' && c <= 'f') return c - 'a' + 10;
    return -1;
}

/* "CHUNK <id> <hex>": decode the hex and add it to out/<id>.out */
void worker_chunk(int w, char *line)
{
    char id[DURABILITY_ID_SIZE];
    unsigned char bytes[CHUNK_BYTES];
    int pos = 0;

    if (sscanf(line, "CHUNK %31s %n", id, &pos) != 1 || pos == 0)
        return;
    char *hex = line + pos;
    int n = strlen(hex) / 2;
    if (n > CHUNK_BYTES)
        return;
    for (int i = 0; i < n; i++)
        bytes[i] = hex_digit(hex[2 * i]) * 16 + hex_digit(hex[2 * i + 1]);

    pthread_mutex_lock(&lock);
    JobRecord *job = durability_find(&store, id);
    if (job != NULL && job_worker[job_index(job)] == w && job->state == JOB_RUNNING)
        durability_output_append(id, bytes, n);
    pthread_mutex_unlock(&lock);
}

/* "RESULT <id> <state>": the job is finished */
void worker_result(int w, char *line)
{
    char id[DURABILITY_ID_SIZE];
    int pos = 0;

    if (sscanf(line, "RESULT %31s %n", id, &pos) != 1 || pos == 0)
        return;
    char *state = line + pos;                    /* e.g. "DONE 0" */

    pthread_mutex_lock(&lock);
    JobRecord *job = durability_find(&store, id);
    if (job != NULL && job_worker[job_index(job)] == w) {
        int i = job_index(job);
        job_worker[i] = -1;
        job_cancel[i] = 0;
        workers[w].running--;                    /* the slot is free again */
        if (job->state == JOB_RUNNING) {
            /* output file on disk first, then the final line in the journal */
            durability_output_finish(id);
            durability_set_final_state(&store, id, state);
            printf("server: job %s finished: %s\n", id, state);
        }
        dispatch();
    }
    pthread_mutex_unlock(&lock);
}

/* The worker disconnected: its RUNNING jobs go back to QUEUED. */
void worker_left(int w)
{
    for (int i = 0; i < DURABILITY_MAX_JOBS; i++) {
        if (job_worker[i] != w)
            continue;
        JobRecord *job = &store.jobs[i];
        job_worker[i] = -1;
        if (job->state == JOB_RUNNING) {
            if (job_cancel[i]) {
                durability_output_finish(job->id);
                durability_set_final_state(&store, job->id, "CANCELLED");
            } else {
                durability_set_state(&store, job->id, "QUEUED");
                job_queued_at[i] = time(NULL);
                printf("server: job %s back to QUEUED\n", job->id);
            }
        }
        job_cancel[i] = 0;
    }
    workers[w].used = 0;
    dispatch();                                  /* maybe another worker is free */
}

void handle_worker(int fd, char *line)
{
    int k, w = -1;
    char buf[MSG_SIZE];

    if (sscanf(line, "WORKER %d", &k) != 1 || k < 1) {
        send_line(fd, "ERROR BAD_REQUEST\n");
        return;
    }

    /* register the worker in a free slot */
    pthread_mutex_lock(&lock);
    for (int i = 0; i < MAX_WORKERS; i++) {
        if (!workers[i].used) {
            w = i;
            break;
        }
    }
    if (w >= 0) {
        worker_count++;
        workers[w].used = 1;
        workers[w].fd = fd;
        workers[w].k = k;
        workers[w].running = 0;
        workers[w].number = worker_count;
        send_line(fd, "READY\n");                /* the worker waits for this */
        printf("server: worker %d connected, K=%d\n", worker_count, k);
        dispatch();                              /* jobs may be waiting */
    }
    pthread_mutex_unlock(&lock);
    if (w < 0) {
        send_line(fd, "ERROR INTERNAL\n");       /* too many workers */
        return;
    }

    /* read CHUNK and RESULT lines until the worker disconnects */
    while (read_line(fd, buf, sizeof buf) >= 0) {
        if (strncmp(buf, "CHUNK ", 6) == 0)
            worker_chunk(w, buf);
        else if (strncmp(buf, "RESULT ", 7) == 0)
            worker_result(w, buf);
    }

    pthread_mutex_lock(&lock);
    printf("server: worker %d disconnected\n", workers[w].number);
    worker_left(w);
    pthread_mutex_unlock(&lock);
}

/* ---------------- one thread per connection ---------------- */

void *connection_thread(void *arg)
{
    int fd = *(int *)arg;
    free(arg);
    char line[MSG_SIZE];

    if (read_line(fd, line, sizeof line) >= 0) {
        if (strncmp(line, "WORKER ", 7) == 0)
            handle_worker(fd, line);
        else
            handle_client(fd, line);
    }
    close(fd);                                   /* no leaked descriptors */
    return NULL;
}

/* ---------------- main ---------------- */

int main(int argc, char *argv[])
{
    if (argc != 2 || atoi(argv[1]) < 1 || atoi(argv[1]) > 65535) {
        fprintf(stderr, "usage: ./server <port>\n");
        return 2;
    }
    int port = atoi(argv[1]);

    setvbuf(stdout, NULL, _IOLBF, 0);            /* print each line at once */
    signal(SIGPIPE, SIG_IGN);                    /* a closed socket: write returns -1 */

    struct sigaction sa;
    memset(&sa, 0, sizeof sa);
    sa.sa_handler = on_sigterm;
    sa.sa_flags = SA_RESTART;
    sigaction(SIGTERM, &sa, NULL);
    sigaction(SIGINT, &sa, NULL);

    for (int i = 0; i < DURABILITY_MAX_JOBS; i++)
        job_worker[i] = -1;

    /* 1. socket + bind. SO_REUSEADDR: a new server can use the port at once.
     *    If the old server is still closing, try again for up to 3 seconds. */
    int listen_fd = socket(AF_INET, SOCK_STREAM, 0);
    int one = 1;
    setsockopt(listen_fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);
    struct sockaddr_in addr;
    memset(&addr, 0, sizeof addr);
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_ANY);    /* all interfaces */
    addr.sin_port = htons(port);

    int tries = 0;
    while (bind(listen_fd, (struct sockaddr *)&addr, sizeof addr) != 0) {
        if (errno != EADDRINUSE || ++tries > 30) {
            perror("server: bind");
            return 1;
        }
        usleep(100000);                          /* 100 ms */
    }

    /* 2. read jobs.log and rebuild the table.
     *    durability_init also turns RUNNING jobs back into QUEUED. */
    if (durability_init(&store) != 0) {
        fprintf(stderr, "server: cannot open jobs.log\n");
        return 1;
    }
    int recovered = 0;
    for (int i = 0; i < DURABILITY_MAX_JOBS; i++) {
        if (store.jobs[i].used) {
            recovered++;
            job_queued_at[i] = time(NULL);
        }
    }
    if (recovered > 0)
        printf("server: recovered %d jobs from jobs.log\n", recovered);

    /* 3. only now start listening */
    listen(listen_fd, 64);
    printf("server: listening on port %d\n", port);

    /* 4. accept loop. poll waits at most 200 ms, so we notice SIGTERM fast. */
    while (!stop_server) {
        struct pollfd p;
        p.fd = listen_fd;
        p.events = POLLIN;
        if (poll(&p, 1, 200) <= 0)
            continue;

        int c = accept(listen_fd, NULL, NULL);
        if (c < 0)
            continue;
        printf("server: client connected\n");

        int *arg = malloc(sizeof(int));
        *arg = c;
        pthread_t t;
        if (pthread_create(&t, NULL, connection_thread, arg) != 0) {
            close(c);
            free(arg);
            continue;
        }
        pthread_detach(t);                       /* the thread cleans up itself */
    }

    /* 5. clean shutdown: close the socket, then the journal, then exit */
    printf("server: SIGTERM received, shutting down\n");
    close(listen_fd);
    pthread_mutex_lock(&lock);                   /* no journal write is half done */
    durability_close(&store);
    exit(0);
}

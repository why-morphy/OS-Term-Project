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
#include <sys/time.h>
#include <time.h>
#include <unistd.h>

#include "durability.h"
#include "journal.h"
#include "protocol.h"
#include "scheduler.h"

#define MAX_WORKERS 16
#define MSG_SIZE (LINE_LIMIT + 2)

pthread_mutex_t lock = PTHREAD_MUTEX_INITIALIZER;

DurabilityStore store;

struct worker_info {
    int used;
    int fd;
    int k;
    int running;
    int number;
};
struct worker_info workers[MAX_WORKERS];
int worker_count = 0;

int job_worker[DURABILITY_MAX_JOBS];
int job_cancel[DURABILITY_MAX_JOBS];
time_t job_queued_at[DURABILITY_MAX_JOBS];

volatile sig_atomic_t stop_server = 0;

void on_sigterm(int sig)
{
    (void)sig;
    stop_server = 1;
}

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

void set_send_timeout(int fd)
{
    struct timeval tv;
    tv.tv_sec = 2;
    tv.tv_usec = 0;
    setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof tv);
}

int job_index(JobRecord *job)
{
    return job - store.jobs;
}

int is_finished(JobRecord *job)
{
    return job->state == JOB_DONE || job->state == JOB_KILLED_TIMEOUT ||
           job->state == JOB_KILLED_SIGNAL || job->state == JOB_CANCELLED;
}

int free_worker(void)
{
    for (int w = 0; w < MAX_WORKERS; w++)
        if (workers[w].used && workers[w].running < workers[w].k)
            return w;
    return -1;
}

SchedulerJob sched_list[DURABILITY_MAX_JOBS];
int sched_index[DURABILITY_MAX_JOBS];

int next_job(time_t now)
{
    int count = 0;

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

        SchedulerJob tmp;
        tmp.priority = job->priority;
        tmp.submit_time = job_queued_at[i];
        int effective = scheduler_effective_priority(&tmp, now);

        if (durability_set_state(&store, job->id, "RUNNING") != 0) {
            printf("server: cannot write jobs.log\n");
            return;
        }
        durability_output_begin(job->id);
        job_worker[i] = w;
        job_cancel[i] = 0;
        workers[w].running++;

        snprintf(msg, sizeof msg, "RUN %s %d %d %s\n",
                 job->id, job->timeout, job->priority, job->command);
        if (send_line(workers[w].fd, msg) != 0) {

            shutdown(workers[w].fd, SHUT_RDWR);
            workers[w].k = 0;
            continue;
        }
        printf("server: job %s sent to worker %d (priority %d, effective %d, waited %lds)\n",
               job->id, workers[w].number, job->priority, effective,
               (long)(now - job_queued_at[i]));
    }
}

void client_submit(int fd, char *line)
{
    int timeout, priority, pos = 0;
    char id[DURABILITY_ID_SIZE];
    char answer[MSG_SIZE];

    if (sscanf(line, "SUBMIT %d %d %n", &timeout, &priority, &pos) != 2 ||
        pos == 0 || line[pos] == '\0' ||
        timeout < 1 || priority < 0 || priority > 9) {
        send_line(fd, "ERROR BAD_REQUEST\n");
        return;
    }
    char *command = line + pos;

    pthread_mutex_lock(&lock);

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

void drop_worker(int w)
{
    if (w < 0)
        return;
    shutdown(workers[w].fd, SHUT_RDWR);
    workers[w].k = 0;
}

void wait_while_running(JobRecord *job, int steps)
{
    for (int t = 0; t < steps && job->state == JOB_RUNNING; t++) {
        pthread_mutex_unlock(&lock);
        usleep(10000);
        pthread_mutex_lock(&lock);
    }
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

        if (durability_save_output(id, "", 0) == 0 &&
            durability_cancel_queued(&store, id) == 0) {
            printf("server: job %s cancelled (was queued)\n", id);
            result = "CANCELLED";
        } else {
            result = NULL;
        }
    } else if (job->state == JOB_RUNNING) {

        int i = job_index(job);
        int w = job_worker[i];
        job_cancel[i] = 1;
        snprintf(msg, sizeof msg, "STOP %s\n", id);
        if (w >= 0 && send_line(workers[w].fd, msg) == 0)
            printf("server: job %s cancel, STOP sent to worker %d\n", id, workers[w].number);
        else
            drop_worker(w);

        wait_while_running(job, 300);

        if (job->state == JOB_RUNNING) {

            printf("server: worker did not confirm cancel of %s, closing it\n", id);
            drop_worker(w);
            wait_while_running(job, 200);
        }
        if (job->state == JOB_CANCELLED)
            result = "CANCELLED";
        else if (is_finished(job))
            result = "ALREADY FINISHED";
        else
            result = NULL;
    } else {
        result = "ALREADY FINISHED";
    }
    pthread_mutex_unlock(&lock);

    if (result == NULL) {
        send_line(fd, "ERROR INTERNAL\n");
        return;
    }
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

    int file = -1;
    struct stat st;
    if (durability_output_path(id, path, sizeof path) == 0)
        file = open(path, O_RDONLY);
    if (file < 0 || fstat(file, &st) != 0) {

        if (file >= 0)
            close(file);
        send_line(fd, "ERROR INTERNAL\n");
        return;
    }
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

int hex_digit(char c)
{
    if (c >= '0' && c <= '9') return c - '0';
    if (c >= 'a' && c <= 'f') return c - 'a' + 10;
    if (c >= 'A' && c <= 'F') return c - 'A' + 10;
    return -1;
}

int worker_chunk(int w, char *line)
{
    char id[DURABILITY_ID_SIZE];
    unsigned char bytes[CHUNK_BYTES];
    int pos = 0;

    if (sscanf(line, "CHUNK %31s %n", id, &pos) != 1 || pos == 0)
        return -1;
    char *hex = line + pos;
    int len = strlen(hex);
    if (len == 0 || len % 2 != 0 || len / 2 > CHUNK_BYTES)
        return -1;
    int n = len / 2;
    for (int i = 0; i < n; i++) {
        int hi = hex_digit(hex[2 * i]);
        int lo = hex_digit(hex[2 * i + 1]);
        if (hi < 0 || lo < 0)
            return -1;
        bytes[i] = hi * 16 + lo;
    }

    pthread_mutex_lock(&lock);
    JobRecord *job = durability_find(&store, id);
    if (job != NULL && job_worker[job_index(job)] == w && job->state == JOB_RUNNING)
        durability_output_append(id, bytes, n);
    pthread_mutex_unlock(&lock);
    return 0;
}

int worker_result(int w, char *line)
{
    char id[DURABILITY_ID_SIZE];
    int pos = 0;

    if (sscanf(line, "RESULT %31s %n", id, &pos) != 1 || pos == 0)
        return -1;
    char *state = line + pos;

    pthread_mutex_lock(&lock);
    JobRecord *job = durability_find(&store, id);
    if (job == NULL || job_worker[job_index(job)] != w) {
        pthread_mutex_unlock(&lock);
        return 0;
    }
    int i = job_index(job);
    if (job->state == JOB_RUNNING) {

        if (durability_output_finish(id) != 0 ||
            durability_set_final_state(&store, id, state) != 0) {
            printf("server: could not save result of %s (%s)\n", id, state);
            pthread_mutex_unlock(&lock);
            return -1;
        }
        printf("server: job %s finished: %s\n", id, state);
    }
    job_worker[i] = -1;
    job_cancel[i] = 0;
    workers[w].running--;
    dispatch();
    pthread_mutex_unlock(&lock);
    return 0;
}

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
    dispatch();
}

void handle_worker(int fd, char *line)
{
    int k, w = -1;
    char buf[MSG_SIZE];

    if (sscanf(line, "WORKER %d", &k) != 1 || k < 1) {
        send_line(fd, "ERROR BAD_REQUEST\n");
        return;
    }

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
        send_line(fd, "READY\n");
        printf("server: worker %d connected, K=%d\n", worker_count, k);
        dispatch();
    }
    pthread_mutex_unlock(&lock);
    if (w < 0) {
        send_line(fd, "ERROR INTERNAL\n");
        return;
    }

    while (read_line(fd, buf, sizeof buf) >= 0) {
        int bad = 0;
        if (strncmp(buf, "CHUNK ", 6) == 0)
            bad = worker_chunk(w, buf);
        else if (strncmp(buf, "RESULT ", 7) == 0)
            bad = worker_result(w, buf);
        else
            bad = -1;
        if (bad) {
            printf("server: bad line from worker %d, closing it\n", workers[w].number);
            break;
        }
    }

    pthread_mutex_lock(&lock);
    printf("server: worker %d disconnected\n", workers[w].number);
    worker_left(w);
    pthread_mutex_unlock(&lock);
}

void *connection_thread(void *arg)
{
    int fd = *(int *)arg;
    free(arg);
    set_send_timeout(fd);
    char line[MSG_SIZE];

    if (read_line(fd, line, sizeof line) >= 0) {
        if (strncmp(line, "WORKER ", 7) == 0)
            handle_worker(fd, line);
        else
            handle_client(fd, line);
    }
    close(fd);
    return NULL;
}

int main(int argc, char *argv[])
{
    if (argc != 2 || atoi(argv[1]) < 1 || atoi(argv[1]) > 65535) {
        fprintf(stderr, "usage: ./server <port>\n");
        return 2;
    }
    int port = atoi(argv[1]);

    setvbuf(stdout, NULL, _IOLBF, 0);
    signal(SIGPIPE, SIG_IGN);

    struct sigaction sa;
    memset(&sa, 0, sizeof sa);
    sa.sa_handler = on_sigterm;
    sa.sa_flags = SA_RESTART;
    sigaction(SIGTERM, &sa, NULL);
    sigaction(SIGINT, &sa, NULL);

    for (int i = 0; i < DURABILITY_MAX_JOBS; i++)
        job_worker[i] = -1;

    int listen_fd = socket(AF_INET, SOCK_STREAM, 0);
    int one = 1;
    setsockopt(listen_fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);
    struct sockaddr_in addr;
    memset(&addr, 0, sizeof addr);
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_ANY);
    addr.sin_port = htons(port);

    int tries = 0;
    while (bind(listen_fd, (struct sockaddr *)&addr, sizeof addr) != 0) {
        if (errno != EADDRINUSE || ++tries > 30) {
            perror("server: bind");
            return 1;
        }
        usleep(100000);
    }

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

    listen(listen_fd, 64);
    printf("server: listening on port %d\n", port);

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
        pthread_detach(t);
    }

    printf("server: SIGTERM received, shutting down\n");
    close(listen_fd);
    pthread_mutex_lock(&lock);
    durability_close(&store);
    exit(0);
}

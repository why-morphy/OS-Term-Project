
#define _GNU_SOURCE
#include "jobs.h"
#include "protocol.h"
#include <errno.h>
#include <limits.h>
#include <netdb.h>
#include <poll.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

static volatile sig_atomic_t stopping;
static void shutdown_requested(int sig) { (void)sig; stopping = 1; }

static int64_t millis(void) {
    struct timespec t;
    clock_gettime(CLOCK_MONOTONIC, &t);
    return (int64_t)t.tv_sec * 1000 + t.tv_nsec / 1000000;
}

static int positive(const char *s) {
    if (s == NULL || *s == 0) return 0;
    for (int i = 0; s[i]; i++)
        if (s[i] < '0' || s[i] > '9') return 0;
    long n = strtol(s, NULL, 10);
    return n > 0 && n <= INT_MAX ? (int)n : 0;
}


static int connect_server(const char *host, const char *port) {
    struct addrinfo hints = {.ai_socktype = SOCK_STREAM}, *list;
    if (getaddrinfo(host, port, &hints, &list)) return -1;
    int fd = -1;
    for (struct addrinfo *a = list; a && !stopping; a = a->ai_next) {
        fd = socket(a->ai_family, SOCK_STREAM | SOCK_CLOEXEC, a->ai_protocol);
        if (fd < 0) continue;
        if (!connect(fd, a->ai_addr, a->ai_addrlen)) break;
        close(fd);
        fd = -1;
    }
    freeaddrinfo(list);
    return fd;
}

static Job *jobs;
static int capacity, ready;


static int valid_id(const char *id) {
    if (id == NULL || strncmp(id, "T10-", 4) != 0) return 0;
    if (id[4] == 0) return 0;
    for (int i = 4; id[i]; i++) {
        if (id[i] < '0' || id[i] > '9') return 0;
    }
    return 1;
}

static int handle(char *line) {
    if (!ready) {
        ready = !strcmp(line, P_READY);
        return ready ? 0 : -1;
    }
    char *verb = strsep(&line," ");
    char *id = strsep(&line," ");
    if (!valid_id(id)) return -1;
    int available = -1;
    for (int i = 0; i < capacity; i++) {
        if (!jobs[i].id[0]) available = i;
        if (!strcmp(jobs[i].id, id)) {
            if (strcmp(verb, P_STOP) || line) return -1;
            if (jobs[i].pid) stop_job(&jobs[i], CANCEL);
            return 0;
        }
    }
    if (!strcmp(verb, P_STOP) && !line) return 0;
    if (strcmp(verb, P_RUN) || available < 0) return -1;
    int timeout = positive(strsep(&line," "));
    char *priority = strsep(&line," ");

    if (!timeout || !priority || strlen(priority)!=1 || *priority<'0' ||
        *priority>'9' || !line || !*line) return -1;
    return start_job(&jobs[available], id, timeout, line);
}


static int receive_lines(int fd) {
    static char line[LINE_LIMIT+1];
    static size_t used;
    char data[4096];
    ssize_t n = recv(fd, data, sizeof data, MSG_DONTWAIT);
    if (n < 0 && (errno == EAGAIN || errno == EINTR)) return 0;
    if (n <= 0) return -1;
    for (ssize_t i = 0; i < n && !stopping; i++) {
        if (data[i]=='\n') {
            line[used] = 0;
            if (handle(line)) return -1;
            used = 0;
        } else {
            if (!data[i] || data[i]=='\r' || used==LINE_LIMIT) return -1;
            line[used++] = data[i];
        }
    }
    return 0;
}


static char tx[LINE_LIMIT+2];
static size_t length, sent;
static int next_slot;

static int prepare_line(void) {
    static const char hex[]="0123456789abcdef";
    unsigned char bytes[CHUNK_BYTES];
    for (int k = 0; k < capacity; k++) {
        int i = next_slot;
        next_slot = (next_slot+1)%capacity;
        Job *j = &jobs[i];
        if (!j->id[0] || j->pid) continue;
        ssize_t n = read(j->output, bytes, sizeof bytes);
        if (n < 0) return errno == EINTR ? 0 : -1;
        if (n == 0) {
            length=snprintf(tx,sizeof tx,P_RESULT " %s %s\n",j->id,j->status);
            close(j->output);
            j->id[0] = 0;
        } else {
            length=snprintf(tx,sizeof tx,P_CHUNK " %s ",j->id);
            for (ssize_t b = 0; b < n; b++) {
                tx[length++] = hex[bytes[b]>>4];
                tx[length++] = hex[bytes[b]&15];
            }
            tx[length++]='\n';
        }
        break;
    }
    return 0;
}

static int flush_line(int fd) {
    ssize_t n = send(fd, tx+sent, length-sent, MSG_DONTWAIT|MSG_NOSIGNAL);
    if (n < 0 && (errno == EINTR || errno == EAGAIN)) return 0;
    if (n <= 0) return -1;
    sent += (size_t)n;
    if (sent == length) {
        sent = 0;
        length = 0;
    }
    return 0;
}


static int serve(int fd) {
    int64_t deadline = 0;
    length=snprintf(tx,sizeof tx,P_WORKER " %d\n",capacity);
    for (;;) {
        if (stopping && !deadline) deadline = millis()+1400;
        if (deadline && millis() >= deadline) return 0;
        int busy = 0;
        for (int i = 0; i < capacity; i++) {
            Job *j = &jobs[i];
            if (!j->id[0]) continue;
            busy = 1;
            if (!j->pid) continue;
            if (stopping) stop_job(j, SHUTDOWN);
            int done = check_job(j);
            if (done < 0 && errno != EINTR) return -1;
            if (done == 1 && lseek(j->output, 0, SEEK_SET) < 0) return -1;
        }
        int children = jobs_reap(jobs, capacity);
        if (children < 0) return -1;
        if (stopping && !busy && !length && !children) return 0;
        if (!length && prepare_line()) return -1;

        struct pollfd p = {fd, 0, 0};
        if (!stopping) p.events |= POLLIN;
        if (length > 0) p.events |= POLLOUT;
        if (poll(&p, 1, 10) < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        if ((p.revents&POLLOUT) && flush_line(fd)) return -1;
        if ((p.revents&POLLIN) && !stopping && receive_lines(fd)) return -1;
        if (p.revents&(POLLERR|POLLHUP|POLLNVAL)) return -1;
    }
}

static void cleanup(void) {
    for (int i = 0; i < capacity; i++) {
        if (jobs[i].pid) stop_job(&jobs[i], SHUTDOWN);
        if (jobs[i].id[0]) close(jobs[i].output);
    }
    int64_t end = millis()+300;
    do {
        for (int i = 0; i < capacity; i++)
            if (jobs[i].pid) check_job(&jobs[i]);
        if (jobs_reap(jobs, capacity) <= 0) break;
        usleep(1000);
    } while (millis() < end);
    free(jobs);
}

int main(int argc, char **argv) {
    setvbuf(stdout, NULL, _IONBF, 0);
    capacity = 1;
    if (argc == 4) capacity = positive(argv[3]);
    if ((argc != 3 && argc != 4) || capacity == 0 ||
        !positive(argv[2]) || positive(argv[2]) > 65535) {
        fprintf(stderr,"usage: ./worker host port [K]\n");
        return 2;
    }
    jobs = calloc(capacity, sizeof *jobs);
    if (!jobs || jobs_init()) return 1;
    struct sigaction sa = {.sa_handler = shutdown_requested};
    sigemptyset(&sa.sa_mask);
    sigaction(SIGTERM, &sa, NULL);
    sigaction(SIGINT, &sa, NULL);
    int fd = connect_server(argv[1], argv[2]);
    if (fd<0) { fprintf(stderr,"worker: connection failed\n"); return 1; }
    printf("worker: connected to %s:%s, K=%d\n",argv[1],argv[2],capacity);
    int rc = serve(fd);
    close(fd);
    cleanup();
    if (rc && !stopping) fprintf(stderr,"worker: connection closed or protocol error\n");
    return rc && !stopping ? 1 : 0;
}

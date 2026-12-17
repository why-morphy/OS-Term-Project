#define _GNU_SOURCE
#include "jobs.h"
#include <fcntl.h>
#include <errno.h>
#include <sys/prctl.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

static int64_t now_ns(void) {
    struct timespec t;
    clock_gettime(CLOCK_MONOTONIC, &t);
    return (int64_t)t.tv_sec * 1000000000 + t.tv_nsec;
}

static void run_child(int fd, const char *cmd) {
    if (setpgid(0, 0) < 0) _exit(126);
    signal(SIGTERM, SIG_DFL);
    signal(SIGINT, SIG_DFL);
    signal(SIGPIPE, SIG_DFL);
    int in = open("/dev/null", O_RDONLY);
    if (in < 0 || dup2(in, 0) < 0 || dup2(fd, 1) < 0 || dup2(fd, 2) < 0)
        _exit(126);
    close(in);
    close(fd);
    execl("/bin/sh", "sh", "-c", cmd, (char *)NULL);
    _exit(127);
}

int start_job(Job *j, const char *id, int seconds, const char *cmd) {
    if (j->id[0] || seconds < 1 || !*cmd || !*id || strlen(id) >= sizeof j->id ||
        strspn(id, "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_") != strlen(id))
        return -1;
    char path[] = "/tmp/os-worker-XXXXXX";
    int fd = mkostemp(path, O_CLOEXEC);
    if (fd < 0) return -1;
    if (unlink(path) < 0) { close(fd); return -1; }
    memset(j, 0, sizeof *j);
    j->output = fd;
    strcpy(j->id, id);
    j->deadline = now_ns() + (int64_t)seconds * 1000000000;
    pid_t pid = fork();
    if (pid == 0) run_child(fd, cmd);
    if (pid < 0) {
        close(fd);
        j->id[0] = 0;
        return -1;
    }
    setpgid(pid, pid);
    j->pid = pid;
    return 0;
}

int stop_job(Job *j, enum reason why) {
    if (!j->pid || j->reason != NORMAL || why == NORMAL) return -1;
    siginfo_t info = {0};
    if (waitid(P_PID, j->pid, &info, WEXITED | WNOHANG | WNOWAIT) || info.si_pid)
        return -1;
    if (kill(-j->pid, SIGKILL)) return -1;
    j->reason = why;
    return 0;
}

int check_job(Job *j) {
    if (!j->pid) return 0;
    if (now_ns() >= j->deadline && j->reason == NORMAL)
        stop_job(j, TIMEOUT);
    siginfo_t info = {0};
    if (waitid(P_PID, j->pid, &info, WEXITED | WNOHANG | WNOWAIT)) return -1;
    if (!info.si_pid) return 0;
    kill(-j->pid, SIGKILL);
    int s;
    pid_t p;
    do {
        p = waitpid(j->pid, &s, 0);
    } while (p < 0 && errno == EINTR);
    if (p < 0) return -1;
    if (j->reason == TIMEOUT) strcpy(j->status, "KILLED TIMEOUT");
    else if (j->reason == CANCEL) strcpy(j->status, "CANCELLED");
    else if (WIFSIGNALED(s)) snprintf(j->status, 64, "KILLED SIGNAL %d", WTERMSIG(s));
    else snprintf(j->status, 64, "DONE %d", WEXITSTATUS(s));
    j->pid = 0;
    return 1;
}

int jobs_init(void) {
    return prctl(PR_SET_CHILD_SUBREAPER, 1L, 0L, 0L, 0L);
}

int jobs_reap(const Job *jobs, size_t count) {
    for (;;) {
        siginfo_t info = {0};
        if (waitid(P_ALL, 0, &info, WEXITED | WNOHANG | WNOWAIT)) {
            if (errno == EINTR) continue;
            return errno == ECHILD ? 0 : -1;
        }
        if (!info.si_pid) return 1;
        for (size_t i = 0; i < count; i++)
            if (jobs[i].pid == info.si_pid) return 1;
        if (waitpid(info.si_pid, NULL, WNOHANG) < 0 && errno != EINTR) return -1;
    }
}

#ifndef JOBS_H
#define JOBS_H

#include <stdint.h>
#include <stddef.h>
#include <sys/types.h>

enum reason {
    NORMAL,
    TIMEOUT,
    CANCEL,
    SHUTDOWN
};

typedef struct {
    pid_t pid;
    char id[64];
    int output;
    char status[64];
    int64_t deadline;
    enum reason reason;
} Job;

int jobs_init(void);
int jobs_reap(const Job *jobs, size_t count);

int start_job(Job *j, const char *id, int seconds, const char *cmd);
int stop_job(Job *j, enum reason why);
int check_job(Job *j);

#endif
// store.h
// job table and journal. include it only in server.c
// call these with table_lock taken
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <fcntl.h>
#include <unistd.h>
#include <errno.h>
#include <sys/stat.h>
#include "journal.h"
#include "protocol.h"

#ifndef TEAM
#define TEAM "T12"
#endif
#define MAX_JOBS 20000

enum state { ST_QUEUED, ST_RUNNING, ST_DONE, ST_TIMEOUT, ST_SIGNAL, ST_CANCELLED };

struct job {
    char id[32];
    int timeout;
    int prio;
    char cmd[4096];
    enum state st;
    int code;   // exit code or signal number
};

// plain array, no malloc
static struct job jobs[MAX_JOBS];
static int njobs = 0;
static long next_id = 1;
static int jfd = -1;    // journal fd, stays open

static struct job *find_job(const char *id)
{
    for (int i = 0; i < njobs; i++) {
        if (strcmp(jobs[i].id, id) == 0)
            return &jobs[i];
    }
    return NULL;
}

// finished jobs never change again
static int is_final(enum state s)
{
    return s == ST_DONE || s == ST_TIMEOUT || s == ST_SIGNAL || s == ST_CANCELLED;
}

// gives text like "DONE 0", status uses the same text
static void text_of(enum state s, int code, char *buf, size_t n)
{
    switch (s) {
    case ST_QUEUED:  snprintf(buf, n, "%s", S_QUEUED); break;
    case ST_RUNNING: snprintf(buf, n, "%s", S_RUNNING); break;
    case ST_DONE:    snprintf(buf, n, "%s %d", S_DONE, code); break;
    case ST_TIMEOUT: snprintf(buf, n, "%s", S_TIMEOUT); break;
    case ST_SIGNAL:  snprintf(buf, n, "%s %d", S_SIGNAL, code); break;
    default:         snprintf(buf, n, "%s", S_CANCELLED); break;
    }
}

// text back to state, returns -1 if we dont know it
static int parse_state(const char *t, enum state *s, int *code)
{
    *code = 0;
    if (strncmp(t, S_QUEUED, strlen(S_QUEUED)) == 0) {
        *s = ST_QUEUED;
    } else if (strncmp(t, S_RUNNING, strlen(S_RUNNING)) == 0) {
        *s = ST_RUNNING;
    } else if (strncmp(t, S_DONE, strlen(S_DONE)) == 0) {
        *s = ST_DONE;
        *code = atoi(t + strlen(S_DONE));
    } else if (strncmp(t, S_TIMEOUT, strlen(S_TIMEOUT)) == 0) {
        *s = ST_TIMEOUT;
    } else if (strncmp(t, S_SIGNAL, strlen(S_SIGNAL)) == 0) {
        *s = ST_SIGNAL;
        *code = atoi(t + strlen(S_SIGNAL));
    } else if (strncmp(t, S_CANCELLED, strlen(S_CANCELLED)) == 0) {
        *s = ST_CANCELLED;
    } else {
        return -1;
    }
    return 0;
}

// changes only the table, never writes to the journal
// (if it did, the replay would write every line again)
// lines we dont understand are skipped
static void apply(const char *line)
{
    char id[32];

    if (strncmp(line, "SUBMIT ", 7) == 0) {
        int timeout, prio, off = 0;

        // SUBMIT T12-7 10 0 sort big.txt
        // command is last because it has spaces
        if (sscanf(line, "SUBMIT %31s %d %d %n", id, &timeout, &prio, &off) != 3 || off == 0)
            return;
        if (line[off] == '\0' || find_job(id) != NULL || njobs >= MAX_JOBS)
            return;

        struct job *j = &jobs[njobs++];
        memset(j, 0, sizeof(*j));
        snprintf(j->id, sizeof(j->id), "%s", id);
        snprintf(j->cmd, sizeof(j->cmd), "%s", line + off);
        j->timeout = timeout;
        j->prio = prio;
        j->st = ST_QUEUED;

        // next_id must stay bigger than every id we saw
        const char *dash = strrchr(id, '-');
        long n = dash ? atol(dash + 1) : 0;
        if (n >= next_id)
            next_id = n + 1;
    } else if (strncmp(line, "STATE ", 6) == 0) {
        enum state s;
        int code;

        if (sscanf(line, "STATE %31s", id) != 1)
            return;
        const char *sp = strchr(line + 6, ' ');
        if (sp == NULL)
            return;
        struct job *j = find_job(id);
        if (j == NULL || is_final(j->st))
            return;
        if (parse_state(sp + 1, &s, &code) != 0)
            return;
        j->st = s;
        j->code = code;
    }
}

// the only function that changes a state
// journal first, then the table
// if the write fails nothing changes
static int store_set_state(struct job *j, enum state s, int code)
{
    char txt[64];
    char line[JOURNAL_LINE];

    if (is_final(j->st))
        return -1;
    text_of(s, code, txt, sizeof(txt));
    snprintf(line, sizeof(line), "STATE %s %s", j->id, txt);
    if (journal_append(jfd, line) != 0)
        return -1;
    apply(line);
    return 0;
}

// new job. the id goes to the client only after the line is on disk
// returns NULL if not accepted, then the server sends ERROR
static struct job *store_submit(const char *cmd, int timeout, int prio)
{
    char id[32];
    char line[JOURNAL_LINE];

    // a newline would break the one line per record
    if (cmd[0] == '\0' || strpbrk(cmd, "\r\n") != NULL)
        return NULL;

    snprintf(id, sizeof(id), "%s-%ld", TEAM, next_id);
    int n = snprintf(line, sizeof(line), "SUBMIT %s %d %d %s", id, timeout, prio, cmd);
    if (n < 0 || n >= (int)sizeof(line))
        return NULL;    // too long, journal takes 4095 bytes max

    if (journal_append(jfd, line) != 0)
        return NULL;
    apply(line);
    return find_job(id);
}

// run once at start before listen()
// first read the whole journal, then fix RUNNING, then open it for writing
static int store_load(void)
{
    char line[JOURNAL_LINE];

    if (mkdir("out", 0755) != 0 && errno != EEXIST)
        return -1;

    int r = journal_read_open("jobs.log");
    if (r < 0)
        return -1;
    while (journal_next(r, line, sizeof(line)) == 1)
        apply(line);
    journal_read_close(r);

    // these were running when the server died, so they start again
    // not written to the journal, a second crash gives the same result
    for (int i = 0; i < njobs; i++) {
        if (jobs[i].st == ST_RUNNING)
            jobs[i].st = ST_QUEUED;
    }

    jfd = journal_open("jobs.log");
    if (jfd < 0)
        return -1;
    return 0;
}

// output of the jobs, one file for each job in out/

static void out_path(char *buf, size_t n, const char *id, const char *ext)
{
    snprintf(buf, n, "out/%s.%s", id, ext);
}

// call before every start of a job, old half output is useless
static void out_begin(const char *id)
{
    char p[96];

    out_path(p, sizeof(p), id, "tmp");
    unlink(p);
}

// add one piece of output
// open and close every time so no fd stays open (row 11)
static int out_chunk(const char *id, const char *data, size_t len)
{
    char p[96];

    out_path(p, sizeof(p), id, "tmp");
    int fd = open(p, O_WRONLY | O_CREAT | O_APPEND, 0644);
    if (fd < 0)
        return -1;
    ssize_t w = write(fd, data, len);
    close(fd);
    return w == (ssize_t)len ? 0 : -1;
}

// job finished. fsync the file and rename tmp to out
// rename is atomic so fetch sees all of the output or nothing
// call this BEFORE store_set_state writes the DONE line
static int out_commit(const char *id)
{
    char tmp[96], fin[96];

    out_path(tmp, sizeof(tmp), id, "tmp");
    out_path(fin, sizeof(fin), id, "out");

    // O_CREAT so a job without output still gets an empty file
    int fd = open(tmp, O_WRONLY | O_CREAT, 0644);
    if (fd < 0)
        return -1;
    int rc = fsync(fd);
    close(fd);
    if (rc != 0 || rename(tmp, fin) != 0)
        return -1;

    // fsync the folder too, for the power cut case
    int d = open("out", O_RDONLY);
    if (d >= 0) {
        fsync(d);
        close(d);
    }
    return 0;
}

// for fetch, gives the fd of the output or -1
// on -1 send an empty answer
static int out_open(const char *id)
{
    char p[96];

    out_path(p, sizeof(p), id, "out");
    return open(p, O_RDONLY);
}

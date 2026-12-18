/*
 * durability.c
 *
 * Team 10 - Durability and Recovery
 *
 * RESPONSIBILITY OF THIS FILE:
 *   1. Keep the server's job table.
 *   2. Append every accepted job and every state change to jobs.log.
 *   3. Rebuild the table from jobs.log after a server restart.
 *   4. Save job output under out/T10-<number>.out.
 *
 * IMPORTANT:
 * This file is a module used by server.c. The sockets, the scheduler queue and
 * the worker connections belong to server.c, scheduler.c and worker.c.
 *
 * THE ONE RULE (Details 2, section 2): write first, then change, then answer.
 *   append_line()  puts the line in jobs.log and waits for the disk (fsync)
 *   apply_line()   changes the table, and never writes to the journal
 *   server.c       answers the client last
 *
 * THREADING:
 * This module does not create a mutex. The server must hold its shared
 * job-table mutex while calling functions that read or modify DurabilityStore.
 */

#define _POSIX_C_SOURCE 200809L

#include "durability.h"
#include "journal.h"

#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

#define JOURNAL_FILE "jobs.log"
#define OUTPUT_DIR "out"
#define TEAM_PREFIX "T10-"

/* Check that an ID belongs to Team 10 and contains a positive number. */
static int get_id_number(const char *id)
{
    char *end = NULL;
    long number;

    if (id == NULL || strncmp(id, TEAM_PREFIX, strlen(TEAM_PREFIX)) != 0)
        return -1;

    number = strtol(id + strlen(TEAM_PREFIX), &end, 10);
    if (end == id + strlen(TEAM_PREFIX) || *end != '\0' ||
        number < 1 || number > INT_MAX)
        return -1;

    return (int)number;
}

/* Find an unused position in the fixed-size job table. */
static JobRecord *free_record(DurabilityStore *store)
{
    size_t i;

    for (i = 0; i < DURABILITY_MAX_JOBS; i++) {
        if (!store->jobs[i].used)
            return &store->jobs[i];
    }
    return NULL;
}

/* Find an existing job by its ID. */
static JobRecord *find_record(DurabilityStore *store, const char *id)
{
    size_t i;

    for (i = 0; i < DURABILITY_MAX_JOBS; i++) {
        if (store->jobs[i].used && strcmp(store->jobs[i].id, id) == 0)
            return &store->jobs[i];
    }
    return NULL;
}

/*
 * Convert journal/protocol state text into fields in a job record.
 * Return 0 for a known state and -1 for invalid text.
 */
static int parse_state(const char *text, JobRecord *job)
{
    int value;
    int used = 0;

    if (strcmp(text, "QUEUED") == 0) {
        job->state = JOB_QUEUED;
        job->exit_code = 0;
        job->signal_number = 0;
        return 0;
    }
    if (strcmp(text, "RUNNING") == 0) {
        job->state = JOB_RUNNING;
        job->exit_code = 0;
        job->signal_number = 0;
        return 0;
    }
    if (sscanf(text, "DONE %d%n", &value, &used) == 1 &&
        text[used] == '\0') {
        job->state = JOB_DONE;
        job->exit_code = value;
        job->signal_number = 0;
        return 0;
    }
    if (strcmp(text, "KILLED TIMEOUT") == 0) {
        job->state = JOB_KILLED_TIMEOUT;
        job->exit_code = 0;
        job->signal_number = 0;
        return 0;
    }
    if (sscanf(text, "KILLED SIGNAL %d%n", &value, &used) == 1 &&
        text[used] == '\0' && value > 0) {
        job->state = JOB_KILLED_SIGNAL;
        job->exit_code = 0;
        job->signal_number = value;
        return 0;
    }
    if (strcmp(text, "CANCELLED") == 0) {
        job->state = JOB_CANCELLED;
        job->exit_code = 0;
        job->signal_number = 0;
        return 0;
    }
    return -1;
}

/*
 * Apply one journal line to memory.
 *
 * IMPORTANT: apply_line() NEVER appends to jobs.log. During startup, the
 * journal is already the source of truth. Writing while replaying would
 * duplicate every old journal entry.
 */
static void apply_line(DurabilityStore *store, const char *line)
{
    char id[DURABILITY_ID_SIZE];
    int timeout;
    int priority;
    int offset = 0;
    int number;
    JobRecord *job;

    if (sscanf(line, "SUBMIT %31s %d %d %n", id, &timeout, &priority,
               &offset) == 3) {
        number = get_id_number(id);
        if (number < 1 || timeout < 1 || priority < 0 || priority > 9 ||
            offset <= 0 || line[offset] == '\0' ||
            strlen(line + offset) >= DURABILITY_COMMAND_SIZE)
            return;

        job = find_record(store, id);
        if (job == NULL) {
            job = free_record(store);
            if (job == NULL)
                return;
            store->count++;
        }

        memset(job, 0, sizeof(*job));
        job->used = 1;
        snprintf(job->id, sizeof(job->id), "%s", id);
        job->timeout = timeout;
        job->priority = priority;
        snprintf(job->command, sizeof(job->command), "%s", line + offset);
        job->state = JOB_QUEUED;

        /* Continue numbering after the largest ID found in the journal. */
        if (number == INT_MAX)
            store->next_id = 0;
        else if (store->next_id > 0 && number >= store->next_id)
            store->next_id = number + 1;
        return;
    }

    offset = 0;
    if (sscanf(line, "STATE %31s %n", id, &offset) == 1 && offset > 0) {
        job = find_record(store, id);
        if (job != NULL)
            (void)parse_state(line + offset, job);
    }
}

/*
 * Add one line to jobs.log and wait until it is on the disk.
 *
 * If it fails half way (for example the disk is full), the bytes that were
 * written are cut off again. Otherwise the next line would be glued onto the
 * broken one, and after a restart both would be skipped: a lost job.
 * If even the cut fails, the journal is closed, so nothing more is accepted;
 * journal_open() repairs the torn line at the next start.
 */
static int append_line(DurabilityStore *store, const char *line)
{
    off_t end = lseek(store->journal_fd, 0, SEEK_END);

    if (end == (off_t)-1)
        return -1;
    if (journal_append(store->journal_fd, line) == 0)
        return 0;
    if (ftruncate(store->journal_fd, end) == -1)
        durability_close(store);
    return -1;
}

/*
 * Startup recovery:
 *   1. Start with an empty in-memory table.
 *   2. Read jobs.log from the beginning and apply every line in order.
 *   3. Open the journal for future appends (this cuts off a torn last line).
 *   4. Change leftover RUNNING jobs to QUEUED and journal that change.
 *
 * server.c calls this before listen(). The scheduler picks jobs straight from
 * this table, so every restored QUEUED job is in the queue again by itself.
 */
int durability_init(DurabilityStore *store)
{
    int read_fd;
    int read_error;
    char line[JOURNAL_LINE];
    size_t i;

    if (store == NULL)
        return -1;

    memset(store, 0, sizeof(*store));
    store->next_id = 1;
    store->journal_fd = -1;

    if (mkdir(OUTPUT_DIR, 0755) == -1 && errno != EEXIST)
        return -1;

    read_fd = journal_read_open(JOURNAL_FILE);
    read_error = errno;
    if (read_fd >= 0) {
        while (journal_next(read_fd, line, sizeof(line)) == 1)
            apply_line(store, line);
        journal_read_close(read_fd);
    } else if (read_error != ENOENT) {
        return -1;
    }

    store->journal_fd = journal_open(JOURNAL_FILE);
    if (store->journal_fd < 0)
        return -1;

    /* A job left RUNNING means the old server died before recording a result. */
    for (i = 0; i < DURABILITY_MAX_JOBS; i++) {
        JobRecord *job = &store->jobs[i];
        if (job->used && job->state == JOB_RUNNING &&
            durability_set_state(store, job->id, "QUEUED") != 0) {
            durability_close(store);
            return -1;
        }
    }

    return 0;
}

/* Close the append descriptor when the server is shutting down. */
void durability_close(DurabilityStore *store)
{
    if (store != NULL && store->journal_fd >= 0) {
        close(store->journal_fd);
        store->journal_fd = -1;
    }
}

/*
 * Submit a job durably.
 * The order is journal first, in-memory table second, caller sends ID third.
 */
int durability_submit(DurabilityStore *store, int timeout, int priority,
                      const char *command, char *id_out, size_t id_out_size)
{
    char line[JOURNAL_LINE];
    char id[DURABILITY_ID_SIZE];
    int written;

    if (store == NULL || command == NULL || id_out == NULL ||
        id_out_size == 0 || store->journal_fd < 0 || store->next_id < 1 ||
        timeout < 1 || priority < 0 || priority > 9 || command[0] == '\0' ||
        strlen(command) >= DURABILITY_COMMAND_SIZE ||
        strchr(command, '\n') != NULL || strchr(command, '\r') != NULL)
        return -1;

    /* Spaces before the command mean nothing; only spaces is no command. */
    command += strspn(command, " \t\v\f");
    if (command[0] == '\0')
        return -1;

    if (free_record(store) == NULL)      /* the table is full */
        return -1;

    written = snprintf(id, sizeof(id), TEAM_PREFIX "%d", store->next_id);
    if (written < 0 || (size_t)written >= sizeof(id) ||
        strlen(id) + strlen(command) + 40 >= sizeof(line) ||
        strlen(id) + 1 > id_out_size)
        return -1;

    written = snprintf(line, sizeof(line), "SUBMIT %s %d %d %s",
                       id, timeout, priority, command);
    if (written < 0 || (size_t)written >= sizeof(line))
        return -1;

    if (append_line(store, line) != 0)   /* first: the line is on the disk */
        return -1;
    apply_line(store, line);             /* then: the table, and next_id */

    /* last: the id goes back to server.c, which answers the client */
    snprintf(id_out, id_out_size, "%s", id);
    return 0;
}

/*
 * Record a state transition.
 * The journal line is synced before the in-memory record is changed.
 */
int durability_set_state(DurabilityStore *store, const char *id,
                         const char *state_text)
{
    char line[JOURNAL_LINE];
    JobRecord checked;
    JobRecord *job;
    int written;

    if (store == NULL || id == NULL || state_text == NULL ||
        store->journal_fd < 0 || get_id_number(id) < 0)
        return -1;

    job = find_record(store, id);
    if (job == NULL)
        return -1;

    /* Try the text on a copy: an invalid state must not reach the journal. */
    checked = *job;
    if (parse_state(state_text, &checked) != 0)
        return -1;

    written = snprintf(line, sizeof(line), "STATE %s %s", id, state_text);
    if (written < 0 || (size_t)written >= sizeof(line))
        return -1;

    if (append_line(store, line) != 0)   /* first: the line is on the disk */
        return -1;
    apply_line(store, line);             /* then: the table */
    return 0;
}

/*
 * Cancel a job that is still QUEUED in the table. The scheduler only looks at
 * QUEUED records, so a cancelled job can never be dispatched afterwards.
 * A RUNNING job is cancelled by server.c: it sends STOP to the worker, and the
 * worker's RESULT <id> CANCELLED arrives in durability_set_final_state().
 */
int durability_cancel_queued(DurabilityStore *store, const char *id)
{
    JobRecord *job;

    job = durability_find(store, id);
    if (job == NULL || job->state != JOB_QUEUED)
        return -1;

    return durability_set_state(store, id, "CANCELLED");
}

/*
 * Record a final state only after the output file is safely on disk.
 *
 * If the server dies between the two, the job is still RUNNING in the journal
 * and simply runs again. The other order could leave a DONE job without output.
 * server.c calls durability_output_append() for every CHUNK before this.
 */
int durability_set_final_state(DurabilityStore *store, const char *id,
                               const char *state_text)
{
    JobRecord *job;
    JobRecord checked_state;
    char path[128];
    int fd;
    int result;

    if (store == NULL || id == NULL || state_text == NULL ||
        durability_output_path(id, path, sizeof(path)) != 0)
        return -1;

    job = durability_find(store, id);
    if (job == NULL)
        return -1;

    checked_state = *job;
    if (parse_state(state_text, &checked_state) != 0 ||
        (checked_state.state != JOB_DONE &&
         checked_state.state != JOB_KILLED_TIMEOUT &&
         checked_state.state != JOB_KILLED_SIGNAL &&
         checked_state.state != JOB_CANCELLED))
        return -1;

    fd = open(path, O_WRONLY | O_CREAT, 0644);
    if (fd < 0)
        return -1;
    result = fsync(fd);
    if (close(fd) == -1)
        result = -1;
    if (result == -1)
        return -1;

    return durability_set_state(store, id, state_text);
}

/* Return a pointer to a record; callers must hold the server's table mutex. */
JobRecord *durability_find(DurabilityStore *store, const char *id)
{
    if (store == NULL || id == NULL)
        return NULL;
    return find_record(store, id);
}

/* Build the output path used by both the writer and the server's FETCH handler. */
int durability_output_path(const char *id, char *path, size_t path_size)
{
    int n;

    if (get_id_number(id) < 0 || path == NULL || path_size == 0)
        return -1;

    n = snprintf(path, path_size, OUTPUT_DIR "/%s.out", id);
    if (n < 0 || (size_t)n >= path_size)
        return -1;
    return 0;
}

/* write() can write fewer bytes than requested, so keep writing until complete. */
static int write_all(int fd, const void *data, size_t length)
{
    const unsigned char *bytes = data;
    size_t done = 0;

    while (done < length) {
        ssize_t n = write(fd, bytes + done, length - done);
        if (n < 0) {
            if (errno == EINTR)
                continue;
            return -1;
        }
        if (n == 0)
            return -1;
        done += (size_t)n;
    }
    return 0;
}

/* Create or clear the output file when a job starts (or is re-run). */
int durability_output_begin(const char *id)
{
    char path[128];
    int fd;

    if (durability_output_path(id, path, sizeof(path)) != 0)
        return -1;
    fd = open(path, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (fd < 0)
        return -1;
    return close(fd) == 0 ? 0 : -1;
}

/*
 * Append one decoded output chunk.
 * The server calls this once for each CHUNK message received from a worker.
 */
int durability_output_append(const char *id, const void *data, size_t length)
{
    char path[128];
    int fd;
    int result;

    if ((data == NULL && length != 0) ||
        durability_output_path(id, path, sizeof(path)) != 0)
        return -1;

    fd = open(path, O_WRONLY | O_CREAT | O_APPEND, 0644);
    if (fd < 0)
        return -1;
    result = write_all(fd, data, length);
    if (close(fd) == -1)
        result = -1;
    return result;
}

/* Flush all output bytes to disk before the final state is journalled. */
int durability_output_finish(const char *id)
{
    char path[128];
    int fd;
    int result;

    if (durability_output_path(id, path, sizeof(path)) != 0)
        return -1;
    fd = open(path, O_WRONLY | O_CREAT, 0644);
    if (fd < 0)
        return -1;
    result = fsync(fd);
    if (close(fd) == -1)
        result = -1;
    return result;
}

/* Save a complete output buffer in one operation when the server has it all. */
int durability_save_output(const char *id, const void *data, size_t length)
{
    char path[128];
    int fd;
    int result;

    if ((data == NULL && length != 0) ||
        durability_output_path(id, path, sizeof(path)) != 0)
        return -1;

    fd = open(path, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (fd < 0)
        return -1;
    result = write_all(fd, data, length);
    if (result == 0 && fsync(fd) == -1)
        result = -1;
    if (close(fd) == -1)
        result = -1;
    return result;
}

/* Format state details exactly as the protocol expects STATUS to display them. */
int durability_format_state(const JobRecord *job, char *buffer, size_t size)
{
    int n;

    if (job == NULL || buffer == NULL || size == 0)
        return -1;

    switch (job->state) {
        case JOB_QUEUED:
            n = snprintf(buffer, size, "QUEUED");
            break;
        case JOB_RUNNING:
            n = snprintf(buffer, size, "RUNNING");
            break;
        case JOB_DONE:
            n = snprintf(buffer, size, "DONE %d", job->exit_code);
            break;
        case JOB_KILLED_TIMEOUT:
            n = snprintf(buffer, size, "KILLED TIMEOUT");
            break;
        case JOB_KILLED_SIGNAL:
            n = snprintf(buffer, size, "KILLED SIGNAL %d", job->signal_number);
            break;
        case JOB_CANCELLED:
            n = snprintf(buffer, size, "CANCELLED");
            break;
        default:
            return -1;
    }

    return n < 0 || (size_t)n >= size ? -1 : 0;
}

/* Return the short state label for code that needs only the state category. */
const char *durability_state_name(const JobRecord *job)
{
    if (job == NULL)
        return "UNKNOWN";

    switch (job->state) {
        case JOB_QUEUED: return "QUEUED";
        case JOB_RUNNING: return "RUNNING";
        case JOB_DONE: return "DONE";
        case JOB_KILLED_TIMEOUT: return "KILLED TIMEOUT";
        case JOB_KILLED_SIGNAL: return "KILLED SIGNAL";
        case JOB_CANCELLED: return "CANCELLED";
    }
    return "UNKNOWN";
}

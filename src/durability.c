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
 * This file is a module used by server.c. It is not a complete server.
 * It deliberately does not implement sockets, the scheduler queue, worker
 * registration, worker assignment, or STOP messages. Comments marked
 * "TEAM INTEGRATION POINT" explain exactly what another owner must provide.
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
 * Startup recovery:
 *   1. Start with an empty in-memory table.
 *   2. Read jobs.log from the beginning.
 *   3. Apply SUBMIT and STATE lines in order.
 *   4. Open the journal for future appends.
 *   5. Change leftover RUNNING jobs to QUEUED and append that change.
 *
 * TEAM INTEGRATION POINT — SCHEDULER OWNER:
 * After durability_init() returns, server.c must loop over the restored
 * records. For each record whose state is JOB_QUEUED, it must insert that
 * job into the scheduler's real queue. This module cannot do that because
 * the scheduler queue and its enqueue function are owned by another member.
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
        if (job->used && job->state == JOB_RUNNING) {
            char state_line[JOURNAL_LINE];
            int n = snprintf(state_line, sizeof(state_line),
                             "STATE %s QUEUED", job->id);
            if (n < 0 || (size_t)n >= sizeof(state_line) ||
                journal_append(store->journal_fd, state_line) != 0) {
                durability_close(store);
                return -1;
            }
            job->state = JOB_QUEUED;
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
    JobRecord *job;
    int written;

    if (store == NULL || command == NULL || id_out == NULL ||
        id_out_size == 0 || store->journal_fd < 0 || store->next_id < 1 ||
        timeout < 1 || priority < 0 || priority > 9 || command[0] == '\0' ||
        strlen(command) >= DURABILITY_COMMAND_SIZE ||
        strchr(command, '\n') != NULL || strchr(command, '\r') != NULL)
        return -1;

    job = free_record(store);
    if (job == NULL || store->count >= DURABILITY_MAX_JOBS)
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

    /* journal_append() calls fsync(): the ID is not returned before durability. */
    if (journal_append(store->journal_fd, line) != 0)
        return -1;

    memset(job, 0, sizeof(*job));
    job->used = 1;
    snprintf(job->id, sizeof(job->id), "%s", id);
    job->timeout = timeout;
    job->priority = priority;
    snprintf(job->command, sizeof(job->command), "%s", command);
    job->state = JOB_QUEUED;

    store->count++;
    if (store->next_id == INT_MAX)
        store->next_id = 0;
    else
        store->next_id++;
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
    JobRecord new_value;
    JobRecord *job;
    int written;

    if (store == NULL || id == NULL || state_text == NULL ||
        store->journal_fd < 0 || get_id_number(id) < 0)
        return -1;

    job = find_record(store, id);
    if (job == NULL)
        return -1;

    new_value = *job;
    if (parse_state(state_text, &new_value) != 0)
        return -1;

    written = snprintf(line, sizeof(line), "STATE %s %s", id, state_text);
    if (written < 0 || (size_t)written >= sizeof(line))
        return -1;

    if (journal_append(store->journal_fd, line) != 0)
        return -1;

    *job = new_value;
    return 0;
}

/*
 * Cancel a job that is still QUEUED in the table.
 *
 * TEAM INTEGRATION POINT — SCHEDULER OWNER:
 * The server must first remove this ID from the scheduler's queue.
 * That queue-removal function is not written here because its data structure
 * is not part of this component. If the queue still contains the ID after
 * this function marks it CANCELLED, the scheduler could dispatch a cancelled
 * job by mistake.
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
 * SERVER/WORKER INTEGRATION POINT:
 * The server must receive every CHUNK from the worker, decode its hex data,
 * append the decoded bytes with durability_output_append(), then call
 * durability_output_finish(). Only after that should it call this function.
 * The network receive loop and CHUNK decoder belong to the server/worker
 * owners, so they are not duplicated in this file.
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

/*
 * TEAM INTEGRATION POINTS NOT IMPLEMENTED IN THIS FILE:
 *
 * 1. CANCEL while RUNNING:
 *    server.c must find which worker owns this job, send STOP <id>, and wait
 *    for RESULT <id> CANCELLED. I need the worker-assignment structure and
 *    the server-to-worker send function from the server/worker owners.
 *
 * 2. Worker disconnect / goodbye:
 *    server.c must detect the lost worker and decide which assigned jobs
 *    need to be changed/requeued. I need the worker registry and assigned
 *    job list from the server owner. The protocol/worker owner must confirm
 *    how disconnects are reported.
 *
 * 3. FETCH network response:
 *    server.c must open the path returned by durability_output_path(), send
 *    "DATA <length>\\n", then send exactly that many bytes. I need the
 *    server's client socket handler and its send-all helper.
 *
 * 4. Scheduler queue restoration:
 *    after durability_init(), server.c must enqueue every restored QUEUED
 *    record. I need the scheduler's queue type and enqueue function.
 *
 * 5. Thread safety:
 *    the server owner must provide the shared mutex and use it around table
 *    operations. This module intentionally does not invent a second mutex,
 *    because two different locks would not protect the same shared state.
 */

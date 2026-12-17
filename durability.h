/*
 * durability.h
 *
 * Team 10 - Durability and Recovery
 *
 * This module owns the persistent job table and the jobs.log journal.
 * It does NOT own the server socket, scheduler queue, worker connections,
 * or worker processes. Those parts belong to other team members.
 *
 * IMPORTANT TEAM INTEGRATION RULE:
 * The server must protect every call that reads or changes DurabilityStore
 * with the same job-table mutex used by the rest of the server.
 */

#ifndef DURABILITY_H
#define DURABILITY_H

#include <stddef.h>

#define DURABILITY_MAX_JOBS 1024
#define DURABILITY_ID_SIZE 32
#define DURABILITY_COMMAND_SIZE 3900
#define DURABILITY_STATE_SIZE 64

/* These are the states stored in the persistent job table. */
typedef enum {
    JOB_QUEUED,
    JOB_RUNNING,
    JOB_DONE,
    JOB_KILLED_TIMEOUT,
    JOB_KILLED_SIGNAL,
    JOB_CANCELLED
} JobState;

/*
 * One record for one submitted command.
 * The server and scheduler can read these fields through durability_find().
 */
typedef struct {
    int used;
    char id[DURABILITY_ID_SIZE];
    int timeout;
    int priority;
    char command[DURABILITY_COMMAND_SIZE];
    JobState state;
    int exit_code;
    int signal_number;
} JobRecord;

/*
 * Persistent storage state.
 * The journal file descriptor stays open while the server is running.
 */
typedef struct {
    JobRecord jobs[DURABILITY_MAX_JOBS];
    size_t count;
    int next_id;
    int journal_fd;
} DurabilityStore;

/*
 * Read jobs.log and rebuild the job table.
 * Any job left RUNNING by a crash is journalled back to QUEUED.
 *
 * SERVER OWNER MUST DO:
 * Call this once during server startup, before accepting client requests
 * or dispatching jobs. Then enqueue all recovered QUEUED jobs into the
 * scheduler queue. Queue restoration is intentionally not done here
 * because the scheduler queue belongs to the scheduler owner.
 */
int durability_init(DurabilityStore *store);

/* Call once during orderly server shutdown. */
void durability_close(DurabilityStore *store);

/*
 * Add a new job.
 * The SUBMIT line is synced to jobs.log BEFORE this function returns the ID.
 *
 * SERVER OWNER MUST DO:
 * After this function succeeds, send id_out to the client. Do not send the
 * ID before this function succeeds.
 *
 * SCHEDULER OWNER MUST DO:
 * Add the newly accepted job to the real scheduler queue after this call.
 */
int durability_submit(DurabilityStore *store, int timeout, int priority,
                      const char *command, char *id_out, size_t id_out_size);

/*
 * Journal a state change before changing the in-memory record.
 * state_text examples: "RUNNING", "QUEUED", "DONE 0",
 * "KILLED TIMEOUT", "KILLED SIGNAL 9", "CANCELLED".
 */
int durability_set_state(DurabilityStore *store, const char *id,
                         const char *state_text);

/*
 * Cancel a QUEUED job in the persistent table.
 *
 * NOT DONE HERE: removing the same job from the scheduler's actual queue.
 * The server must ask the scheduler owner for a queue_remove(id) operation,
 * call that operation first, and only then call this function.
 */
int durability_cancel_queued(DurabilityStore *store, const char *id);

/*
 * Mark a job as finished only after its output file is synced.
 * Call output_finish() first; this function checks/syncs the output file
 * and then journals the final state.
 */
int durability_set_final_state(DurabilityStore *store, const char *id,
                               const char *state_text);

/* Find a job record. The returned pointer is owned by DurabilityStore. */
JobRecord *durability_find(DurabilityStore *store, const char *id);

/*
 * Output storage API.
 * The server receives decoded CHUNK messages from the worker and passes
 * their bytes to output_append(). It must call output_finish() after the
 * last chunk and before recording a final job state.
 */
int durability_output_begin(const char *id);
int durability_output_append(const char *id, const void *data, size_t length);
int durability_output_finish(const char *id);

/* Convenience function when the complete output buffer is already available. */
int durability_save_output(const char *id, const void *data, size_t length);

/* Build the path that the server opens when handling FETCH. */
int durability_output_path(const char *id, char *path, size_t path_size);

/* Convert the stored state into the exact state text used by the protocol. */
int durability_format_state(const JobRecord *job, char *buffer, size_t size);
const char *durability_state_name(const JobRecord *job);

#endif

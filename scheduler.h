#ifndef SCHEDULER_H
#define SCHEDULER_H

#include <time.h>

#define SCHEDULER_MAX_PRIORITY 9
#define SCHEDULER_AGING_INTERVAL 5

typedef enum {
    SCHED_QUEUED = 0,
    SCHED_RUNNING,
    SCHED_DONE,
    SCHED_CANCELLED,
    SCHED_KILLED
} SchedulerState;

typedef struct {
    char id[32];
    int priority;          /* Initial priority: 0..9 */
    time_t submit_time;    /* Time when the job entered the queue */
    SchedulerState state;
} SchedulerJob;

/*
 * Returns the effective priority at 'now'.
 * The value is capped at 9.
 */
int scheduler_effective_priority(const SchedulerJob *job, time_t now);

/*
 * Returns the array index of the best QUEUED job, or -1 if none exists.
 * Higher effective priority wins.
 * On a tie, the job with the earlier submit_time wins.
 * If submit_time is also equal, the earlier array entry wins.
 */
int scheduler_select_next(const SchedulerJob jobs[], int count, time_t now);

#endif

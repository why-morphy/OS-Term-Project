#include "scheduler.h"

int scheduler_effective_priority(const SchedulerJob *job, time_t now)
{
    int waiting_seconds;
    int aging_bonus;
    int result;

    if (job == 0)
        return 0;

    waiting_seconds = (int)difftime(now, job->submit_time);

    if (waiting_seconds < 0)
        waiting_seconds = 0;

    aging_bonus = waiting_seconds / SCHEDULER_AGING_INTERVAL;
    result = job->priority + aging_bonus;

    if (result > SCHEDULER_MAX_PRIORITY)
        result = SCHEDULER_MAX_PRIORITY;

    if (result < 0)
        result = 0;

    return result;
}

int scheduler_select_next(const SchedulerJob jobs[], int count, time_t now)
{
    int best = -1;
    int i;

    if (jobs == 0 || count <= 0)
        return -1;

    for (i = 0; i < count; i++) {
        int current_priority;
        int best_priority;

        if (jobs[i].state != SCHED_QUEUED)
            continue;

        if (best == -1) {
            best = i;
            continue;
        }

        current_priority = scheduler_effective_priority(&jobs[i], now);
        best_priority = scheduler_effective_priority(&jobs[best], now);

        if (current_priority > best_priority) {
            best = i;
        } else if (current_priority == best_priority &&
                   jobs[i].submit_time < jobs[best].submit_time) {
            best = i;
        }
    }

    return best;
}

#include <stdio.h>
#include "scheduler.h"

int main(void)
{
    SchedulerJob jobs[4] = {
        {"A", 2, 100, SCHED_QUEUED},
        {"B", 8, 100, SCHED_QUEUED},
        {"C", 1, 100, SCHED_QUEUED},
        {"D", 4, 100, SCHED_QUEUED}
    };
    int selected;

    selected = scheduler_select_next(jobs, 4, 100);
    printf("At t=0: %s\n", selected >= 0 ? jobs[selected].id : "NONE");
    if (selected >= 0)
        jobs[selected].state = SCHED_DONE;

    selected = scheduler_select_next(jobs, 4, 105);
    printf("At t=5: %s\n", selected >= 0 ? jobs[selected].id : "NONE");
    if (selected >= 0)
        jobs[selected].state = SCHED_DONE;

    selected = scheduler_select_next(jobs, 4, 110);
    printf("At t=10: %s\n", selected >= 0 ? jobs[selected].id : "NONE");
    if (selected >= 0)
        jobs[selected].state = SCHED_DONE;

    selected = scheduler_select_next(jobs, 4, 115);
    printf("At t=15: %s\n", selected >= 0 ? jobs[selected].id : "NONE");

    return 0;
}

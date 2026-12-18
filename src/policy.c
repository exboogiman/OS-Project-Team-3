#include "policy.h"

/* Priority with aging: 9 is the highest, 0 (the default) the lowest.
 * Every AGING_STEP seconds in the queue add one level, so a low job
 * that waits long enough overtakes newer high ones and never starves.
 * Ties go to the shorter timeout, then to the older job (FIFO). */

const char *policy_name(void)
{
    return "priority with aging";
}

int policy_effective(const struct job *j, time_t now)
{
    return j->prio + (int)((now - j->queued_at) / AGING_STEP);
}

struct job *policy_next(time_t now)
{
    struct job *best = NULL;
    int best_eff = -1;

    for (int i = 0; i < job_count(); i++) {
        struct job *j = job_at(i);
        int eff;
        if (j->state != QUEUED)
            continue;
        eff = policy_effective(j, now);
        if (!best || eff > best_eff ||
            (eff == best_eff && (j->timeout < best->timeout ||
                                 (j->timeout == best->timeout && j->num < best->num)))) {
            best = j;
            best_eff = eff;
        }
    }
    return best;
}

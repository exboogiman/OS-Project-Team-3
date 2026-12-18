#ifndef POLICY_H
#define POLICY_H

#include "jobs.h"

#define AGING_STEP 10

const char *policy_name(void);
struct job *policy_next(time_t now);
int policy_effective(const struct job *j, time_t now);

#endif

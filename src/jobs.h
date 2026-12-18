#ifndef JOBS_H
#define JOBS_H

#include <pthread.h>
#include <stddef.h>
#include <time.h>

enum job_state {
    QUEUED,
    RUNNING,
    DONE,
    KILLED_TIMEOUT,
    KILLED_SIGNAL,
    CANCELLED
};

struct job {
    int num;
    char id[32];
    char *cmd;
    int timeout;
    int prio;
    enum job_state state;
    int code;
    time_t queued_at;
    int worker;
};

/* Every function below expects jobs_lock to be held by the caller, except
 * jobs_init (runs before any thread exists) and the two output-file calls. */
extern pthread_mutex_t jobs_lock;
extern pthread_cond_t jobs_changed;

extern char jobs_boot_info[160];

int jobs_init(const char *journal_path);
struct job *job_submit(const char *cmd, int timeout, int prio);
int set_state(struct job *j, enum job_state st, int code);
struct job *job_find(const char *id);
int job_count(void);
struct job *job_at(int i);
int job_finished(const struct job *j);
void job_status(const struct job *j, char *buf, size_t size);

int job_save_output(const char *id, const char *data, size_t n);
char *job_load_output(const char *id, size_t *n);

#endif

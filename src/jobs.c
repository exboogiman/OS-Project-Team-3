#define _GNU_SOURCE
#include "jobs.h"
#include "journal.h"
#include "proto.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>

#define OUT_DIR "out"

pthread_mutex_t jobs_lock = PTHREAD_MUTEX_INITIALIZER;
pthread_cond_t jobs_changed = PTHREAD_COND_INITIALIZER;

static struct job **table;
static int njobs, cap;
static int next_num = 1;
static int jfd = -1;
char jobs_boot_info[160];

static const char *state_names[] = {
    "QUEUED", "RUNNING", "DONE", "KILLED TIMEOUT", "KILLED SIGNAL", "CANCELLED"
};

struct job *job_find(const char *id)
{
    for (int i = 0; i < njobs; i++)
        if (strcmp(table[i]->id, id) == 0)
            return table[i];
    return NULL;
}

int job_count(void) { return njobs; }
struct job *job_at(int i) { return table[i]; }

int job_finished(const struct job *j)
{
    return j->state != QUEUED && j->state != RUNNING;
}

void job_status(const struct job *j, char *buf, size_t size)
{
    if (j->state == DONE || j->state == KILLED_SIGNAL)
        snprintf(buf, size, "%s %s %d", j->id, state_names[j->state], j->code);
    else
        snprintf(buf, size, "%s %s", j->id, state_names[j->state]);
}

static int parse_state(const char *s, enum job_state *st, int *code)
{
    *code = 0;
    for (int i = 0; i <= CANCELLED; i++) {
        size_t n = strlen(state_names[i]);
        if (strncmp(s, state_names[i], n) == 0 && (s[n] == '\0' || s[n] == ' ')) {
            *st = (enum job_state)i;
            if (s[n] == ' ')
                *code = atoi(s + n + 1);
            return 0;
        }
    }
    return -1;
}

/* Changes the table only. Never writes the journal: it is used both for
 * live changes (after the line is on disk) and for the replay at start. */
static void apply(const char *line)
{
    char id[32];
    int timeout, prio, off = 0;

    if (sscanf(line, "SUBMIT %31s %d %d %n", id, &timeout, &prio, &off) == 3 && off > 0) {
        struct job *j;
        const char *dash = strrchr(id, '-');
        if (job_find(id) || !dash)
            return;
        j = calloc(1, sizeof *j);
        snprintf(j->id, sizeof j->id, "%s", id);
        j->num = atoi(dash + 1);
        j->cmd = strdup(line + off);
        j->timeout = timeout;
        j->prio = prio;
        j->state = QUEUED;
        j->queued_at = time(NULL);
        j->worker = -1;
        if (njobs == cap) {
            cap = cap ? cap * 2 : 64;
            table = realloc(table, cap * sizeof *table);
        }
        table[njobs++] = j;
        if (j->num >= next_num)
            next_num = j->num + 1;
    } else if (sscanf(line, "STATE %31s %n", id, &off) == 1 && off > 0) {
        struct job *j = job_find(id);
        enum job_state st;
        int code;
        if (!j || parse_state(line + off, &st, &code) < 0)
            return;
        j->state = st;
        j->code = code;
        if (st == QUEUED)
            j->queued_at = time(NULL);
        if (st != RUNNING)
            j->worker = -1;
    }
}

/* The one door for every change: journal first, then the table. */
static int record(const char *line)
{
    if (journal_append(jfd, line) != 0)
        return -1;
    apply(line);
    return 0;
}

struct job *job_submit(const char *cmd, int timeout, int prio)
{
    char line[JOURNAL_LINE], id[32];

    snprintf(id, sizeof id, "%s-%d", TEAM, next_num);
    if (snprintf(line, sizeof line, "SUBMIT %s %d %d %s", id, timeout, prio, cmd) >= (int)sizeof line)
        return NULL;
    if (record(line) != 0)
        return NULL;
    return job_find(id);
}

int set_state(struct job *j, enum job_state st, int code)
{
    char line[JOURNAL_LINE];

    if (st == DONE || st == KILLED_SIGNAL)
        snprintf(line, sizeof line, "STATE %s %s %d", j->id, state_names[st], code);
    else
        snprintf(line, sizeof line, "STATE %s %s", j->id, state_names[st]);
    return record(line);
}

int jobs_init(const char *path)
{
    char line[JOURNAL_LINE];
    int r = journal_read_open(path), replayed = 0, requeued = 0;

    while (journal_next(r, line, sizeof line) == 1) {
        apply(line);
        replayed++;
    }
    journal_read_close(r);

    jfd = journal_open(path);
    if (jfd < 0)
        return -1;
    fcntl(jfd, F_SETFD, FD_CLOEXEC);
    mkdir(OUT_DIR, 0755);

    for (int i = 0; i < njobs; i++)
        if (table[i]->state == RUNNING) {
            set_state(table[i], QUEUED, 0);
            requeued++;
        }
    snprintf(jobs_boot_info, sizeof jobs_boot_info,
             "server: journal %s: %d lines replayed, %d jobs, %d requeued, next id %s-%d",
             path, replayed, njobs, requeued, TEAM, next_num);
    return 0;
}

int job_save_output(const char *id, const char *data, size_t n)
{
    char path[64], tmp[72];
    int fd;

    snprintf(path, sizeof path, OUT_DIR "/%s", id);
    snprintf(tmp, sizeof tmp, "%s.tmp", path);
    fd = open(tmp, O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
    if (fd < 0)
        return -1;
    if ((n && write(fd, data, n) != (ssize_t)n) || fsync(fd) != 0) {
        close(fd);
        unlink(tmp);
        return -1;
    }
    close(fd);
    if (rename(tmp, path) != 0)
        return -1;
    fd = open(OUT_DIR, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (fd >= 0) {
        fsync(fd);
        close(fd);
    }
    return 0;
}

char *job_load_output(const char *id, size_t *n)
{
    char path[64];
    struct stat sb;
    char *data;
    int fd;

    snprintf(path, sizeof path, OUT_DIR "/%s", id);
    *n = 0;
    fd = open(path, O_RDONLY | O_CLOEXEC);
    if (fd < 0)
        return calloc(1, 1);
    if (fstat(fd, &sb) < 0 || sb.st_size > OUT_LIMIT) {
        close(fd);
        return calloc(1, 1);
    }
    data = malloc(sb.st_size + 1);
    if (data && read_full(fd, data, sb.st_size) == 0) {
        *n = sb.st_size;
    } else if (data) {
        data[0] = '\0';
    }
    close(fd);
    return data;
}

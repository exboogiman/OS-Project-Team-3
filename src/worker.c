#define _GNU_SOURCE
#include "proto.h"

#include <errno.h>
#include <fcntl.h>
#include <poll.h>
#include <pthread.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

#define MAX_SLOTS 64
#define GRACE 0.5

enum reason { NONE, TIMEOUT, CANCEL, SHUTDOWN };

struct slot {
    int used;
    char id[32];
    char *cmd;
    int timeout;
    pid_t pid;
    enum reason why;
};

static struct slot slots[MAX_SLOTS];
static int running;
static int server_fd = -1;
static pthread_mutex_t lock = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t slot_freed = PTHREAD_COND_INITIALIZER;
static pthread_mutex_t send_lock = PTHREAD_MUTEX_INITIALIZER;

static double now(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return ts.tv_sec + ts.tv_nsec / 1e9;
}

/* kill the whole process group, not only the shell */
static void kill_job(struct slot *s, enum reason why)
{
    if (s->why == NONE)
        s->why = why;
    if (s->pid > 0)
        kill(-s->pid, SIGKILL);
}

static void report(const char *id, const char *result, const char *out, size_t n)
{
    pthread_mutex_lock(&send_lock);
    if (send_line(server_fd, "RESULT %s %s", id, result) == 0)
        send_blob(server_fd, out, n);
    pthread_mutex_unlock(&send_lock);
}

/* The only place that forks. */
static void *run_job(void *arg)
{
    struct slot *s = arg;
    char *out = malloc(OUT_LIMIT);
    char result[64];
    size_t n = 0;
    int p[2], st;
    pid_t pid;

    if (!out || pipe2(p, O_CLOEXEC) < 0) {
        snprintf(result, sizeof result, "KILLED SIGNAL 0");
        goto finish;
    }
    pid = fork();
    if (pid == 0) {
        int devnull = open("/dev/null", O_RDONLY);
        sigset_t none;
        sigemptyset(&none);
        sigprocmask(SIG_SETMASK, &none, NULL);
        signal(SIGPIPE, SIG_DFL);
        setpgid(0, 0);
        if (devnull >= 0) {
            dup2(devnull, STDIN_FILENO);
            close(devnull);
        }
        dup2(p[1], STDOUT_FILENO);
        dup2(p[1], STDERR_FILENO);
        execl("/bin/sh", "sh", "-c", s->cmd, (char *)NULL);
        _exit(127);
    }
    close(p[1]);
    if (pid < 0) {
        close(p[0]);
        snprintf(result, sizeof result, "KILLED SIGNAL 0");
        goto finish;
    }
    setpgid(pid, pid);

    pthread_mutex_lock(&lock);
    s->pid = pid;
    if (s->why != NONE)
        kill(-pid, SIGKILL);
    pthread_mutex_unlock(&lock);
    printf("worker: started %s pid=%d timeout=%ds: %s\n", s->id, pid, s->timeout, s->cmd);

    double deadline = now() + s->timeout + GRACE;
    int timed_out = 0;
    char buf[4096];
    for (;;) {
        struct pollfd pfd = { .fd = p[0], .events = POLLIN };
        double left = deadline - now();
        int ms = timed_out ? 1000 : (left > 1e6 ? 1000000000 : (int)(left * 1000));
        if (!timed_out && ms <= 0) {
            pthread_mutex_lock(&lock);
            kill_job(s, TIMEOUT);
            pthread_mutex_unlock(&lock);
            timed_out = 1;
            continue;
        }
        int r = poll(&pfd, 1, ms);
        if (r < 0 && errno == EINTR)
            continue;
        if (r == 0) {
            if (timed_out)
                break;      /* killed, but something outside the group still holds the pipe */
            continue;
        }
        ssize_t got = read(p[0], buf, sizeof buf);
        if (got < 0 && errno == EINTR)
            continue;
        if (got <= 0)
            break;
        if (n < OUT_LIMIT) {
            size_t keep = (size_t)got < OUT_LIMIT - n ? (size_t)got : OUT_LIMIT - n;
            memcpy(out + n, buf, keep);
            n += keep;
        }
    }
    close(p[0]);
    while (waitpid(pid, &st, 0) < 0 && errno == EINTR)
        ;

    pthread_mutex_lock(&lock);
    s->pid = 0;
    if (s->why == TIMEOUT)
        snprintf(result, sizeof result, "KILLED TIMEOUT");
    else if (s->why == CANCEL)
        snprintf(result, sizeof result, "CANCELLED");
    else if (WIFEXITED(st))
        snprintf(result, sizeof result, "DONE %d", WEXITSTATUS(st));
    else
        snprintf(result, sizeof result, "KILLED SIGNAL %d", WIFSIGNALED(st) ? WTERMSIG(st) : 0);
    pthread_mutex_unlock(&lock);

finish:
    printf("worker: %s finished: %s (%zu bytes of output)\n", s->id, result, n);
    report(s->id, result, out ? out : "", n);
    free(out);

    pthread_mutex_lock(&lock);
    free(s->cmd);
    s->used = 0;
    s->pid = 0;
    running--;
    pthread_cond_broadcast(&slot_freed);
    pthread_mutex_unlock(&lock);
    return NULL;
}

static void start_job(const char *id, int timeout, const char *cmd)
{
    pthread_t t;
    struct slot *s = NULL;

    pthread_mutex_lock(&lock);
    for (int i = 0; i < MAX_SLOTS; i++)
        if (!slots[i].used) {
            s = &slots[i];
            break;
        }
    if (s) {
        s->used = 1;
        snprintf(s->id, sizeof s->id, "%s", id);
        s->cmd = strdup(cmd);
        s->timeout = timeout;
        s->pid = 0;
        s->why = NONE;
        running++;
    }
    pthread_mutex_unlock(&lock);
    if (!s) {
        report(id, "KILLED SIGNAL 0", "", 0);
        return;
    }
    if (pthread_create(&t, NULL, run_job, s) != 0) {
        pthread_mutex_lock(&lock);
        free(s->cmd);
        s->used = 0;
        running--;
        pthread_mutex_unlock(&lock);
        report(id, "KILLED SIGNAL 0", "", 0);
        return;
    }
    pthread_detach(t);
}

static void cancel_job(const char *id)
{
    pthread_mutex_lock(&lock);
    for (int i = 0; i < MAX_SLOTS; i++)
        if (slots[i].used && strcmp(slots[i].id, id) == 0) {
            kill_job(&slots[i], CANCEL);
            printf("worker: cancelling %s\n", id);
        }
    pthread_mutex_unlock(&lock);
}

/* kill everything, wait (at most ~1.5 s) until every job thread has reaped and reported */
static void shutdown_jobs(void)
{
    struct timespec until;

    clock_gettime(CLOCK_REALTIME, &until);
    until.tv_nsec += 500000000;
    until.tv_sec += 1 + until.tv_nsec / 1000000000;
    until.tv_nsec %= 1000000000;

    pthread_mutex_lock(&lock);
    for (int i = 0; i < MAX_SLOTS; i++)
        if (slots[i].used)
            kill_job(&slots[i], SHUTDOWN);
    while (running > 0)
        if (pthread_cond_timedwait(&slot_freed, &lock, &until) == ETIMEDOUT)
            break;
    pthread_mutex_unlock(&lock);
}

static void *signal_thread(void *arg)
{
    sigset_t *set = arg;
    int sig;

    sigwait(set, &sig);
    printf("worker: got signal %d, killing running jobs\n", sig);
    shutdown_jobs();
    printf("worker: exiting\n");
    fflush(stdout);
    _exit(0);
}

int main(int argc, char **argv)
{
    static sigset_t set;
    char line[MSG_MAX], id[32];
    pthread_t t;
    int k = 1, timeout, off;

    if (argc < 3 || argc > 4) {
        fprintf(stderr, "usage: worker <server-host> <server-port> [K]\n");
        return 1;
    }
    if (argc == 4 && (k = atoi(argv[3])) < 1) {
        fprintf(stderr, "worker: K must be at least 1\n");
        return 1;
    }
    if (k > MAX_SLOTS)
        k = MAX_SLOTS;
    setvbuf(stdout, NULL, _IOLBF, 0);
    signal(SIGPIPE, SIG_IGN);
    sigemptyset(&set);
    sigaddset(&set, SIGTERM);
    sigaddset(&set, SIGINT);
    pthread_sigmask(SIG_BLOCK, &set, NULL);

    server_fd = net_connect(argv[1], argv[2]);
    if (server_fd < 0) {
        fprintf(stderr, "worker: cannot connect to %s:%s\n", argv[1], argv[2]);
        return 3;
    }
    if (send_line(server_fd, "HELLO %d", k) < 0) {
        fprintf(stderr, "worker: cannot talk to the server\n");
        return 3;
    }
    printf("worker: connected to %s:%s, K=%d\n", argv[1], argv[2], k);

    pthread_create(&t, NULL, signal_thread, &set);
    pthread_detach(t);

    while (read_line(server_fd, line, sizeof line) > 0) {
        off = 0;
        if (sscanf(line, "RUN %31s %d %n", id, &timeout, &off) == 2 && off > 0)
            start_job(id, timeout, line + off);
        else if (sscanf(line, "KILL %31s", id) == 1)
            cancel_job(id);
    }

    printf("worker: server closed the connection, stopping\n");
    shutdown_jobs();
    return 0;
}

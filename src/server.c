#define _GNU_SOURCE
#include "jobs.h"
#include "policy.h"
#include "proto.h"

#include <arpa/inet.h>
#include <errno.h>
#include <netinet/in.h>
#include <pthread.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

#define MAX_WORKERS 256

struct worker {
    int fd;
    int k;
    int busy;
    int alive;
    char addr[64];
    pthread_mutex_t send_lock;
};

struct conn {
    int fd;
    char addr[64];
};

static struct worker workers[MAX_WORKERS];
static int nworkers;
static int listen_fd = -1;

static int worker_send(int w, const char *fmt, const char *id, int timeout, const char *cmd)
{
    int r;

    pthread_mutex_lock(&workers[w].send_lock);
    r = send_line(workers[w].fd, fmt, id, timeout, cmd);
    pthread_mutex_unlock(&workers[w].send_lock);
    return r;
}

/* ---------- dispatch: the policy picks, a free slot receives ---------- */

static int free_worker(void)
{
    int best = -1;

    for (int i = 0; i < nworkers; i++) {
        struct worker *w = &workers[i];
        if (!w->alive || w->busy >= w->k)
            continue;
        if (best < 0 || w->k - w->busy > workers[best].k - workers[best].busy)
            best = i;
    }
    return best;
}

static void *dispatcher(void *arg)
{
    (void)arg;
    pthread_mutex_lock(&jobs_lock);
    for (;;) {
        time_t now = time(NULL);
        int w = free_worker();
        struct job *j = w >= 0 ? policy_next(now) : NULL;

        if (!j) {
            pthread_cond_wait(&jobs_changed, &jobs_lock);
            continue;
        }
        int eff = policy_effective(j, now);
        long waited = (long)(now - j->queued_at);
        if (set_state(j, RUNNING, 0) != 0) {
            fprintf(stderr, "server: journal write failed for %s\n", j->id);
            pthread_mutex_unlock(&jobs_lock);
            sleep(1);
            pthread_mutex_lock(&jobs_lock);
            continue;
        }
        j->worker = w;
        workers[w].busy++;
        printf("server: dispatch %s prio=%d eff=%d waited=%lds -> worker %d (%d/%d busy)\n",
               j->id, j->prio, eff, waited, w, workers[w].busy, workers[w].k);
        if (worker_send(w, "RUN %s %d %s", j->id, j->timeout, j->cmd) < 0)
            printf("server: could not send %s to worker %d\n", j->id, w);
    }
    return NULL;
}

/* ---------- worker connections ---------- */

static int parse_result(const char *s, enum job_state *st, int *code)
{
    *code = 0;
    if (sscanf(s, "DONE %d", code) == 1) {
        *st = DONE;
    } else if (strcmp(s, "KILLED TIMEOUT") == 0) {
        *st = KILLED_TIMEOUT;
    } else if (sscanf(s, "KILLED SIGNAL %d", code) == 1) {
        *st = KILLED_SIGNAL;
    } else if (strcmp(s, "CANCELLED") == 0) {
        *st = CANCELLED;
    } else {
        return -1;
    }
    return 0;
}

static void serve_worker(struct conn *c, int k)
{
    char line[MSG_MAX], id[32];
    int w, off;

    pthread_mutex_lock(&jobs_lock);
    if (nworkers == MAX_WORKERS) {
        pthread_mutex_unlock(&jobs_lock);
        return;
    }
    w = nworkers++;
    workers[w].fd = c->fd;
    workers[w].k = k > 0 ? k : 1;
    workers[w].busy = 0;
    workers[w].alive = 1;
    snprintf(workers[w].addr, sizeof workers[w].addr, "%s", c->addr);
    pthread_mutex_init(&workers[w].send_lock, NULL);
    printf("server: worker %d connected from %s, K=%d\n", w, c->addr, workers[w].k);
    pthread_cond_broadcast(&jobs_changed);
    pthread_mutex_unlock(&jobs_lock);

    while (read_line(c->fd, line, sizeof line) > 0) {
        enum job_state st;
        size_t n = 0;
        char *out;
        int code;

        off = 0;
        if (sscanf(line, "RESULT %31s %n", id, &off) != 1 || off == 0)
            continue;
        out = read_blob(c->fd, &n);
        if (!out)
            break;
        if (parse_result(line + off, &st, &code) == 0)
            job_save_output(id, out, n);
        free(out);

        pthread_mutex_lock(&jobs_lock);
        struct job *j = job_find(id);
        if (workers[w].busy > 0)
            workers[w].busy--;
        if (j && j->state == RUNNING && j->worker == w && parse_result(line + off, &st, &code) == 0) {
            if (set_state(j, st, code) == 0)
                printf("server: job %s finished: %s\n", id, line + off);
        } else if (j) {
            printf("server: late report for %s (%s), slot freed\n", id, line + off);
        }
        pthread_cond_broadcast(&jobs_changed);
        pthread_mutex_unlock(&jobs_lock);
    }

    pthread_mutex_lock(&jobs_lock);
    workers[w].alive = 0;
    printf("server: worker %d disconnected\n", w);
    for (int i = 0; i < job_count(); i++) {
        struct job *j = job_at(i);
        if (j->state == RUNNING && j->worker == w) {
            set_state(j, QUEUED, 0);
            printf("server: job %s back to QUEUED (its worker left)\n", j->id);
        }
    }
    pthread_cond_broadcast(&jobs_changed);
    pthread_mutex_unlock(&jobs_lock);
}

/* ---------- client connections ---------- */

static void client_request(int fd, char *line)
{
    char id[32], st[128];
    struct job *j;
    int timeout, prio, off = 0;

    if (sscanf(line, "SUBMIT %d %d %n", &timeout, &prio, &off) == 2 && off > 0) {
        if (timeout < 1 || prio < 0 || prio > 9 || line[off] == '\0') {
            send_line(fd, "ERR bad submit");
            return;
        }
        pthread_mutex_lock(&jobs_lock);
        j = job_submit(line + off, timeout, prio);
        if (j) {
            snprintf(id, sizeof id, "%s", j->id);
            printf("server: job %s accepted: timeout=%d prio=%d cmd=%s\n", j->id, timeout, prio, j->cmd);
            pthread_cond_broadcast(&jobs_changed);
        }
        pthread_mutex_unlock(&jobs_lock);
        if (j)
            send_line(fd, "OK %s", id);   /* only after the SUBMIT line is on disk */
        else
            send_line(fd, "ERR journal");
        return;
    }

    if (sscanf(line, "STATUS %31s", id) == 1) {
        pthread_mutex_lock(&jobs_lock);
        j = job_find(id);
        if (j)
            job_status(j, st, sizeof st);
        pthread_mutex_unlock(&jobs_lock);
        if (j)
            send_line(fd, "OK %s", st);
        else
            send_line(fd, "ERR %s UNKNOWN", id);
        return;
    }

    if (sscanf(line, "CANCEL %31s", id) == 1) {
        const char *answer = "OK %s CANCELLED";
        pthread_mutex_lock(&jobs_lock);
        j = job_find(id);
        if (!j) {
            answer = "ERR %s UNKNOWN";
        } else if (job_finished(j)) {
            answer = "ERR %s ALREADY FINISHED";
        } else {
            int w = j->state == RUNNING ? j->worker : -1;
            if (set_state(j, CANCELLED, 0) != 0) {
                answer = "ERR %s journal";
            } else {
                printf("server: job %s cancelled\n", id);
                if (w >= 0 && workers[w].alive)
                    worker_send(w, "KILL %s", id, 0, "");
                pthread_cond_broadcast(&jobs_changed);
            }
        }
        pthread_mutex_unlock(&jobs_lock);
        send_line(fd, answer, id);
        return;
    }

    if (sscanf(line, "FETCH %31s", id) == 1) {
        int known, finished = 0;
        pthread_mutex_lock(&jobs_lock);
        j = job_find(id);
        known = j != NULL;
        if (j)
            finished = job_finished(j);
        pthread_mutex_unlock(&jobs_lock);
        if (!known) {
            send_line(fd, "ERR %s UNKNOWN", id);
        } else if (!finished) {
            send_line(fd, "ERR %s NOT FINISHED", id);
        } else {
            size_t n;
            char *out = job_load_output(id, &n);
            send_line(fd, "DATA");
            send_blob(fd, out ? out : "", out ? n : 0);
            free(out);
        }
        return;
    }

    send_line(fd, "ERR unknown request");
}

static void *connection(void *arg)
{
    struct conn *c = arg;
    char line[MSG_MAX];
    int k;

    if (read_line(c->fd, line, sizeof line) > 0) {
        if (sscanf(line, "HELLO %d", &k) == 1) {
            serve_worker(c, k);
        } else {
            printf("server: client connected from %s\n", c->addr);
            do
                client_request(c->fd, line);
            while (read_line(c->fd, line, sizeof line) > 0);
        }
    }
    close(c->fd);
    free(c);
    return NULL;
}

/* ---------- shutdown ---------- */

static void *signal_thread(void *arg)
{
    sigset_t *set = arg;
    int sig;

    sigwait(set, &sig);
    printf("server: got signal %d, shutting down\n", sig);
    close(listen_fd);
    fflush(stdout);
    _exit(0);
}

int main(int argc, char **argv)
{
    static sigset_t set;
    pthread_t t;
    int port;

    if (argc != 2 || (port = atoi(argv[1])) <= 0) {
        fprintf(stderr, "usage: server <port>\n");
        return 1;
    }
    setvbuf(stdout, NULL, _IOLBF, 0);
    signal(SIGPIPE, SIG_IGN);
    sigemptyset(&set);
    sigaddset(&set, SIGTERM);
    sigaddset(&set, SIGINT);
    pthread_sigmask(SIG_BLOCK, &set, NULL);

    if (jobs_init("jobs.log") != 0) {
        perror("server: jobs.log");
        return 1;
    }
    listen_fd = net_listen(port);
    if (listen_fd < 0) {
        perror("server: listen");
        return 1;
    }
    printf("server: listening on port %d\n", port);
    printf("%s\n", jobs_boot_info);
    printf("server: policy: %s\n", policy_name());

    pthread_create(&t, NULL, signal_thread, &set);
    pthread_detach(t);
    pthread_create(&t, NULL, dispatcher, NULL);
    pthread_detach(t);

    for (;;) {
        struct sockaddr_in a;
        socklen_t len = sizeof a;
        int fd = accept4(listen_fd, (struct sockaddr *)&a, &len, SOCK_CLOEXEC);
        struct conn *c;

        if (fd < 0) {
            if (errno == EINTR || errno == ECONNABORTED || errno == EMFILE)
                continue;
            perror("server: accept");
            break;
        }
        c = malloc(sizeof *c);
        c->fd = fd;
        snprintf(c->addr, sizeof c->addr, "%s:%d", inet_ntoa(a.sin_addr), ntohs(a.sin_port));
        if (pthread_create(&t, NULL, connection, c) != 0) {
            close(fd);
            free(c);
            continue;
        }
        pthread_detach(t);
    }
    return 1;
}

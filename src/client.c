#define _GNU_SOURCE
#include "proto.h"

#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

static void usage(void)
{
    fprintf(stderr,
            "usage: client <host> <port> submit \"<command>\" <timeout> [priority]\n"
            "       client <host> <port> status|cancel|fetch <id>\n");
    exit(4);
}

static void lost(void)
{
    fprintf(stderr, "client: connection to server lost\n");
    exit(3);
}

static int is_number(const char *s)
{
    if (!*s)
        return 0;
    for (; *s; s++)
        if (*s < '0' || *s > '9')
            return 0;
    return 1;
}

int main(int argc, char **argv)
{
    char reply[MSG_MAX];
    const char *verb;
    int fd;

    if (argc < 5)
        usage();
    signal(SIGPIPE, SIG_IGN);
    verb = argv[3];

    if (strcmp(verb, "submit") == 0) {
        if (argc < 6 || argc > 7 || !is_number(argv[5]) || atoi(argv[5]) < 1)
            usage();
        if (argc == 7 && (!is_number(argv[6]) || atoi(argv[6]) > 9))
            usage();
        if (strchr(argv[4], '\n') || argv[4][0] == '\0') {
            fprintf(stderr, "client: the command must be one non-empty line\n");
            return 4;
        }
    } else if (strcmp(verb, "status") && strcmp(verb, "cancel") && strcmp(verb, "fetch")) {
        usage();
    } else if (argc != 5) {
        usage();
    }

    fd = net_connect(argv[1], argv[2]);
    if (fd < 0) {
        fprintf(stderr, "client: cannot connect to %s:%s\n", argv[1], argv[2]);
        return 3;
    }

    if (strcmp(verb, "submit") == 0) {
        if (send_line(fd, "SUBMIT %d %d %s", atoi(argv[5]), argc == 7 ? atoi(argv[6]) : 0, argv[4]) < 0)
            lost();
        if (read_line(fd, reply, sizeof reply) <= 0)
            lost();
        if (strncmp(reply, "OK ", 3) != 0) {
            fprintf(stderr, "client: %s\n", reply);
            return 1;
        }
        printf("%s\n", reply + 3);
        return 0;
    }

    if (strcmp(verb, "status") == 0) {
        if (send_line(fd, "STATUS %s", argv[4]) < 0 || read_line(fd, reply, sizeof reply) <= 0)
            lost();
        if (strncmp(reply, "OK ", 3) == 0) {
            printf("%s\n", reply + 3);
            return 0;
        }
        printf("%s\n", reply + 4);
        return 2;
    }

    if (strcmp(verb, "cancel") == 0) {
        if (send_line(fd, "CANCEL %s", argv[4]) < 0 || read_line(fd, reply, sizeof reply) <= 0)
            lost();
        if (strncmp(reply, "OK ", 3) == 0) {
            printf("%s\n", reply + 3);
            return 0;
        }
        printf("%s\n", reply + 4);
        return strstr(reply, "UNKNOWN") ? 2 : 1;
    }

    /* fetch */
    if (send_line(fd, "FETCH %s", argv[4]) < 0 || read_line(fd, reply, sizeof reply) <= 0)
        lost();
    if (strcmp(reply, "DATA") == 0) {
        size_t n;
        char *data = read_blob(fd, &n);
        if (!data)
            lost();
        fwrite(data, 1, n, stdout);
        free(data);
        close(fd);
        return 0;
    }
    if (strstr(reply, "UNKNOWN")) {
        printf("%s\n", reply + 4);
        return 2;
    }
    fprintf(stderr, "%s\n", reply + 4);
    return 1;
}

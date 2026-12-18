#ifndef PROTO_H
#define PROTO_H

#include <stddef.h>

#define TEAM "T3"

#define MSG_MAX   8192
#define OUT_LIMIT (1024 * 1024)

int net_listen(int port);
int net_connect(const char *host, const char *port);

int send_all(int fd, const void *buf, size_t n);
int send_line(int fd, const char *fmt, ...);
int read_line(int fd, char *buf, size_t size);
int read_full(int fd, void *buf, size_t n);

int send_blob(int fd, const char *data, size_t n);
char *read_blob(int fd, size_t *n);

#endif

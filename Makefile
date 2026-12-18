CC      = gcc
CFLAGS  = -Wall -Wextra -O2 -pthread

SERVER_SRC = src/server.c src/jobs.c src/policy.c src/proto.c
WORKER_SRC = src/worker.c src/proto.c
CLIENT_SRC = src/client.c src/proto.c
HEADERS    = src/proto.h src/jobs.h src/policy.h src/journal.h

all: server worker client

server: $(SERVER_SRC) $(HEADERS)
	$(CC) $(CFLAGS) -o server $(SERVER_SRC)

worker: $(WORKER_SRC) src/proto.h
	$(CC) $(CFLAGS) -o worker $(WORKER_SRC)

client: $(CLIENT_SRC) src/proto.h
	$(CC) $(CFLAGS) -o client $(CLIENT_SRC)

clean:
	rm -f server worker client

.PHONY: all clean

# Team 10 Makefile
# make        - builds server, worker and client
# make clean  - removes them
# make test   - runs the 13 rows (tests/selfcheck.sh)

# all .c files of the server go here (add the scheduler file when it is ready)
SERVER_SRC = src/server.c src/durability.c

all: server worker client

server: $(SERVER_SRC) src/durability.h src/journal.h src/protocol.h
	gcc -Wall -pthread -o server $(SERVER_SRC)

worker: src/worker.c src/jobs.c src/jobs.h src/protocol.h
	gcc -Wall -o worker src/worker.c src/jobs.c

client: src/client.c src/client_net.h src/protocol.h
	gcc -Wall -o client src/client.c

test: all
	bash tests/selfcheck.sh

clean:
	rm -f server worker client

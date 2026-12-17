/* client.c — one request, one answer.
   Example: ./client localhost 5000 submit "echo hello" 10 */
#define _POSIX_C_SOURCE 200809L
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <signal.h>
#include <limits.h>
#include "client_net.h"
#include "protocol.h"

static int digits(const char *s) {
    if (*s == '\0') return 0;
    for (int i = 0; s[i] != '\0'; i++) {
        if (s[i] < '0' || s[i] > '9') return 0;
    }
    return 1;
}

/* -1 means invalid input. Zero is a valid priority. */
static long number(const char *s) {
    if (!digits(s)) return -1;
    errno = 0;
    long value = strtol(s, NULL, 10);
    if (errno != 0) return -1;
    return value;
}

static int job_id(const char *s) {
    if (s[0] != 'T') return 0;
    int i = 1;
    while (s[i] >= '0' && s[i] <= '9') i++;
    return i > 1 && s[i] == '-' && digits(s + i + 1);
}

/* Keep the whole command together, including spaces. */
static int make_request(int argc, char *argv[], char *buf, int size) {
    char *verb = argv[3];
    char *arg = argv[4];

    if (strcmp(verb, "submit") == 0) {
        if (argc != 6 && argc != 7) return -1;
        if (!arg[0] || strpbrk(arg, "\r\n")) return -1;
        long seconds = number(argv[5]);
        long priority = 0;
        if (argc == 7) priority = number(argv[6]);
        if (seconds < 1 || seconds > INT_MAX) return -1;
        if (priority < 0 || priority > 9) return -1;
        return snprintf(buf, size, P_SUBMIT " %ld %ld %s\n", seconds, priority, arg);
    }

    if (argc != 5 || !arg[0] || strpbrk(arg, " \t\r\n")) return -1;
    if (strcmp(verb, "status") == 0) return snprintf(buf, size, P_STATUS " %s\n", arg);
    if (strcmp(verb, "cancel") == 0) return snprintf(buf, size, P_CANCEL " %s\n", arg);
    if (strcmp(verb, "fetch") == 0) return snprintf(buf, size, P_FETCH " %s\n", arg);
    return -1;
}

/* Save all bytes first. A broken connection must not print half a result. */
static int receive_output(int c, FILE *file, long left) {
    char buf[4096];
    while (left > 0) {
        int count = sizeof buf;
        if (left < count) count = left;
        int n = read(c, buf, count);
        if (n == -1 && errno == EINTR) continue;
        if (n <= 0) return 3;
        if (fwrite(buf, 1, n, file) != (size_t)n) return 3;
        left -= n;
    }

    if (fseek(file, 0, SEEK_SET) != 0) return 3;
    size_t n;
    while ((n = fread(buf, 1, sizeof buf, file)) > 0) {
        if (write_all(STDOUT_FILENO, buf, n) == -1) return 3;
    }
    if (ferror(file)) return 3;
    return 0;
}

static int valid_state(const char *state) {
    if (strcmp(state, S_QUEUED) == 0) return 1;
    if (strcmp(state, S_RUNNING) == 0) return 1;
    if (strcmp(state, S_CANCELLED) == 0) return 1;
    if (strcmp(state, S_TIMEOUT) == 0) return 1;
    int len = strlen(S_DONE " ");
    if (strncmp(state, S_DONE " ", len) == 0) return digits(state + len);
    len = strlen(S_SIGNAL " ");
    if (strncmp(state, S_SIGNAL " ", len) == 0) return digits(state + len);
    return 0;
}

static int print_reply(int c, char *verb, char *id, char *reply) {
    if (strncmp(reply, P_ERROR " ", strlen(P_ERROR " ")) == 0) {
        fprintf(stderr, "%s\n", reply);
        return 3;
    }
    if (strcmp(verb, "submit") == 0) {
        if (!job_id(reply)) return 3;
        printf("%s\n", reply);
        return 0;
    }

    int prefix = strlen(P_DATA " ");
    if (strcmp(verb, "fetch") == 0 && strncmp(reply, P_DATA " ", prefix) == 0) {
        long length = number(reply + prefix);
        if (length < 0) return 3;
        if (length == 0) return 0;
        FILE *file = tmpfile();
        if (file == NULL) return 3;
        int result = receive_output(c, file, length);
        fclose(file);
        return result;
    }

    /* Other replies start with the requested id, then a space. */
    char *space = strchr(reply, ' ');
    if (space == NULL) return 3;
    *space = '\0';
    if (strcmp(reply, id) != 0) return 3;
    char *state = space + 1;

    if (strcmp(state, S_UNKNOWN) == 0) {
        printf("%s %s\n", id, state);
        return 2;
    }
    if (strcmp(verb, "fetch") == 0) {
        if (strcmp(state, S_PENDING) != 0) return 3;
        fprintf(stderr, "%s %s\n", id, state);
        return 1;
    }
    if (strcmp(verb, "cancel") == 0) {
        if (strcmp(state, S_FINISHED) == 0) {
            printf("%s %s\n", id, state);
            return 1;
        }
        if (strcmp(state, S_CANCELLED) != 0) return 3;
    }
    if (!valid_state(state)) return 3;
    printf("%s %s\n", id, state);
    return 0;
}

int main(int argc, char *argv[]) {
    char message[LINE_LIMIT + 2], reply[LINE_LIMIT + 1];
    int len = -1;
    if (argc >= 5) {
        long port = number(argv[2]);
        if (port >= 1 && port <= 65535)
            len = make_request(argc, argv, message, sizeof message);
    }
    if (len < 0 || len >= (int)sizeof message) {
        fprintf(stderr, "client: invalid arguments\n");
        return 3;
    }

    signal(SIGPIPE, SIG_IGN);  /* let write report a closed connection */
    int c = client_connect(argv[1], argv[2]);
    if (c == -1) {
        fprintf(stderr, "client: cannot connect to %s:%s\n", argv[1], argv[2]);
        return 3;
    }

    int result = 3;
    if (write_all(c, message, len) == 0 && read_line(c, reply, sizeof reply) > 0)
        result = print_reply(c, argv[3], argv[4], reply);

    close(c);
    if (fflush(stdout) != 0 || ferror(stdout)) return 3;
    return result;
}

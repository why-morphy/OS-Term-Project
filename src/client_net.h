/* Client helpers adapted from SOC3010 HW2 net.h. */
#ifndef CLIENT_NET_H
#define CLIENT_NET_H
#include <errno.h>
#include <string.h>
#include <netdb.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

/* Return -1 so main can print the required error and exit with 3. */
static int client_connect(const char *host, const char *port) {
    struct addrinfo hints, *list, *p;
    memset(&hints, 0, sizeof hints);
    hints.ai_socktype = SOCK_STREAM;
    if (getaddrinfo(host, port, &hints, &list) != 0) return -1;

    int c = -1;
    struct timeval wait_time = {5, 0};
    for (p = list; p != NULL; p = p->ai_next) {
        c = socket(p->ai_family, p->ai_socktype, p->ai_protocol);
        if (c == -1) continue;

        if (setsockopt(c, SOL_SOCKET, SO_RCVTIMEO, &wait_time, sizeof wait_time) == 0 &&
            setsockopt(c, SOL_SOCKET, SO_SNDTIMEO, &wait_time, sizeof wait_time) == 0 &&
            connect(c, p->ai_addr, p->ai_addrlen) == 0) break;

        close(c);
        c = -1;
    }
    freeaddrinfo(list);
    return c;
}

/* A write may send only part of the message. */
static int write_all(int fd, const char *buf, int size) {
    int sent = 0;
    while (sent < size) {
        int n = write(fd, buf + sent, size - sent);
        if (n == -1 && errno == EINTR) continue;
        if (n <= 0) return -1;
        sent += n;
    }
    return 0;
}

/* Stop exactly at LF. The next byte may belong to fetch output. */
static int read_line(int c, char *buf, int size) {
    int n = 0;
    char ch;
    while (n < size) {
        int count = read(c, &ch, 1);
        if (count == -1 && errno == EINTR) continue;
        if (count <= 0 || ch == '\0' || ch == '\r') return -1;
        if (ch == '\n') {
            buf[n] = '\0';
            return n;
        }
        buf[n++] = ch;
    }
    return -1;
}
#endif

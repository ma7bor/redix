/* Timed, validated GET/SET load client for a chosen value size.
 *
 * usage: io_client PORT CLIENTS PIPELINE VALUE_BYTES SECONDS get|set
 *
 * Each connection works on its own key. SET replies are compared in full. GET
 * replies are checked for length, framing, and one payload byte in every 4 KiB
 * plus the last one. Any mismatch fails the run.
 */
#include <arpa/inet.h>
#include <errno.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <pthread.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

static int port, clients, depth;
static size_t size;
static double seconds;
static int writing;
static char *payload;

typedef struct {
    pthread_t thread;
    int id, failed;
    long long ops;
    double elapsed;
} Worker;

static double now(void) {
    struct timespec t;
    clock_gettime(CLOCK_MONOTONIC, &t);
    return (double)t.tv_sec + (double)t.tv_nsec / 1e9;
}

static int send_all(int fd, const char *buf, size_t len) {
    while (len) {
        ssize_t n = send(fd, buf, len, 0);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) return -1;
        buf += n;
        len -= (size_t)n;
    }
    return 0;
}

static int recv_all(int fd, char *buf, size_t len) {
    while (len) {
        ssize_t n = recv(fd, buf, len, 0);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) return -1;
        buf += n;
        len -= (size_t)n;
    }
    return 0;
}

static size_t put_set(char *out, const char *key) {
    int n = sprintf(out, "*3\r\n$3\r\nSET\r\n$%zu\r\n%s\r\n$%zu\r\n", strlen(key), key, size);
    memcpy(out + n, payload, size);
    memcpy(out + n + size, "\r\n", 2);
    return (size_t)n + size + 2;
}

static int check_get(const char *reply, const char *head, size_t head_len) {
    if (memcmp(reply, head, head_len)) return -1;
    const char *body = reply + head_len;
    for (size_t i = 0; i < size; i += 4096)
        if (body[i] != payload[i]) return -1;
    return body[size - 1] == payload[size - 1] && !memcmp(body + size, "\r\n", 2) ? 0 : -1;
}

static void *work(void *arg) {
    Worker *w = arg;
    w->failed = 1;
    int fd = socket(AF_INET, SOCK_STREAM, 0), one = 1;
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
    struct sockaddr_in to = {0};
    to.sin_family = AF_INET;
    to.sin_port = htons((uint16_t)port);
    to.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    if (connect(fd, (struct sockaddr *)&to, sizeof(to))) return NULL;

    char key[32], head[32], ok[5];
    snprintf(key, sizeof(key), "io:%06d", w->id);
    size_t head_len = (size_t)snprintf(head, sizeof(head), "$%zu\r\n", size);
    size_t reply = writing ? 5 : head_len + size + 2;
    char *out = malloc((size_t)depth * (size + 128)), *in = malloc(reply * (size_t)depth);
    if (!out || !in) return NULL;

    /* The key exists before timing starts, for reads and writes alike. */
    if (send_all(fd, out, put_set(out, key)) || recv_all(fd, ok, 5) || memcmp(ok, "+OK\r\n", 5))
        return NULL;
    size_t len = 0;
    for (int i = 0; i < depth; i++)
        len += writing ? put_set(out + len, key)
                       : (size_t)sprintf(out + len, "*2\r\n$3\r\nGET\r\n$%zu\r\n%s\r\n", strlen(key), key);

    double start = now(), end = start;
    while (end - start < seconds) {
        if (send_all(fd, out, len) || recv_all(fd, in, reply * (size_t)depth)) return NULL;
        for (int i = 0; i < depth; i++) {
            const char *r = in + (size_t)i * reply;
            if (writing ? memcmp(r, "+OK\r\n", 5) : check_get(r, head, head_len)) return NULL;
        }
        w->ops += depth;
        end = now();
    }
    w->elapsed = end - start;
    w->failed = 0;
    close(fd);
    return NULL;
}

int main(int argc, char **argv) {
    if (argc != 7) {
        fprintf(stderr, "usage: %s port clients pipeline value_bytes seconds get|set\n", argv[0]);
        return 2;
    }
    port = atoi(argv[1]);
    clients = atoi(argv[2]);
    depth = atoi(argv[3]);
    size = (size_t)atoll(argv[4]);
    seconds = atof(argv[5]);
    writing = !strcmp(argv[6], "set");
    if (clients < 1 || depth < 1 || size < 1) return 2;
    payload = malloc(size);
    for (size_t i = 0; i < size; i++) payload[i] = (char)('a' + (i / 4096 + i) % 26);
    Worker *w = calloc((size_t)clients, sizeof(*w));
    for (int i = 0; i < clients; i++) {
        w[i].id = i;
        pthread_create(&w[i].thread, NULL, work, &w[i]);
    }
    long long ops = 0;
    double rps = 0;
    int failed = 0;
    for (int i = 0; i < clients; i++) {
        pthread_join(w[i].thread, NULL);
        ops += w[i].ops;
        failed += w[i].failed;
        if (w[i].elapsed > 0) rps += (double)w[i].ops / w[i].elapsed;
    }
    printf("{\"ops\":%lld,\"failed\":%d,\"rps\":%.1f,\"gbps\":%.4f}\n", ops, failed, rps,
           rps * (double)size / 1e9);
    return failed != 0;
}

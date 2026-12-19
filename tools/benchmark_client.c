/* Validated multi-connection pipelined RESP2 load client. */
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

#define KEYS 1024
#define MAX_PIPE 256
#define VAL_LEN 64

typedef struct {
    pthread_mutex_t m;
    pthread_cond_t c;
    int n, count, gen;
} Barrier;

static void barrier_init(Barrier *b, int n) {
    pthread_mutex_init(&b->m, NULL); pthread_cond_init(&b->c, NULL);
    b->n = n; b->count = 0; b->gen = 0;
}
static void barrier_wait(Barrier *b) {
    pthread_mutex_lock(&b->m);
    int gen = b->gen;
    if (++b->count == b->n) { b->count = 0; b->gen++; pthread_cond_broadcast(&b->c); }
    else while (b->gen == gen) pthread_cond_wait(&b->c, &b->m);
    pthread_mutex_unlock(&b->m);
}

typedef struct {
    int pipeline;
    long long ops;
    int mode; /* 0=get,1=set,2=mixed */
    long long done, errors;
    uint64_t rng;
    double elapsed;
} Job;

static char get_cmds[KEYS][96];
static int get_lens[KEYS];
static char set_cmds[KEYS][192];
static int set_lens[KEYS];
static char payload[VAL_LEN];
static const char expect_get[71] = "$64\r\n"
    "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\r\n";

static uint64_t rng_next(uint64_t *s) {
    uint64_t x = *s;
    x ^= x << 13; x ^= x >> 7; x ^= x << 17;
    *s = x;
    return x;
}

static int send_all(int fd, const char *buf, size_t len) {
    while (len) {
        ssize_t n = send(fd, buf, len, 0);
        if (n < 0) { if (errno == EINTR) continue; return -1; }
        if (n == 0) return -1;
        buf += n; len -= (size_t)n;
    }
    return 0;
}

static int ensure(int fd, char *rbuf, size_t rcap, size_t *rpos, size_t *rlen, size_t need) {
    if (*rlen - *rpos >= need) return 0;
    if (*rpos > 0) {
        memmove(rbuf, rbuf + *rpos, *rlen - *rpos);
        *rlen -= *rpos; *rpos = 0;
    }
    while (*rlen < need) {
        ssize_t n = recv(fd, rbuf + *rlen, rcap - *rlen, 0);
        if (n < 0) { if (errno == EINTR) continue; return -1; }
        if (n == 0) return -1;
        *rlen += (size_t)n;
    }
    return 0;
}

static int read_reply(int fd, int is_set, char *rbuf, size_t rcap, size_t *rpos, size_t *rlen) {
    if (is_set) {
        if (ensure(fd, rbuf, rcap, rpos, rlen, 5)) return -1;
        int ok = memcmp(rbuf + *rpos, "+OK\r\n", 5) == 0;
        *rpos += 5;
        return ok ? 0 : -2;
    }
    if (ensure(fd, rbuf, rcap, rpos, rlen, sizeof(expect_get))) return -1;
    int ok = memcmp(rbuf + *rpos, expect_get, sizeof(expect_get)) == 0;
    *rpos += sizeof(expect_get);
    return ok ? 0 : -2;
}

typedef struct {
    Job *job;
    const char *host;
    int port;
    Barrier *barrier;
} Arg;

static void *run_thread(void *p) {
    Arg *a = p;
    Job *w = a->job;
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) { w->errors++; return NULL; }
    int one = 1;
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_port = htons((uint16_t)a->port);
    inet_pton(AF_INET, a->host, &addr.sin_addr);
    if (connect(fd, (struct sockaddr *)&addr, sizeof(addr)) != 0) {
        w->errors++; close(fd); return NULL;
    }
    int pipe = w->pipeline;
    size_t scap = (size_t)pipe * 160 + 1024;
    size_t rcap = (size_t)pipe * 128 + 4096;
    char *sbuf = malloc(scap);
    char *rbuf = malloc(rcap);
    unsigned char *is_set = malloc((size_t)pipe);
    if (!sbuf || !rbuf || !is_set) { w->errors++; return NULL; }
    size_t rpos = 0, rlen = 0;
    uint64_t rng = w->rng;
    long long warm = 4096;
    while (warm > 0) {
        int batch = pipe; if (batch > warm) batch = (int)warm;
        char *out = sbuf;
        for (int i = 0; i < batch; i++) {
            int set = (w->mode == 1) || (w->mode == 2 && (rng_next(&rng) % 5 == 0));
            int k = (int)(rng_next(&rng) % KEYS);
            is_set[i] = (unsigned char)set;
            if (set) { memcpy(out, set_cmds[k], (size_t)set_lens[k]); out += set_lens[k]; }
            else { memcpy(out, get_cmds[k], (size_t)get_lens[k]); out += get_lens[k]; }
        }
        if (send_all(fd, sbuf, (size_t)(out - sbuf))) { w->errors++; break; }
        for (int i = 0; i < batch; i++)
            if (read_reply(fd, is_set[i], rbuf, rcap, &rpos, &rlen)) { w->errors++; break; }
        warm -= batch;
    }
    barrier_wait(a->barrier);
    struct timespec t0, t1;
    clock_gettime(CLOCK_MONOTONIC, &t0);
    long long target = w->ops;
    while (w->errors == 0 && w->done < target) {
        int batch = pipe;
        if ((long long)batch > target - w->done) batch = (int)(target - w->done);
        char *out = sbuf;
        for (int i = 0; i < batch; i++) {
            int set = (w->mode == 1) || (w->mode == 2 && (rng_next(&rng) % 5 == 0));
            int k = (int)(rng_next(&rng) % KEYS);
            is_set[i] = (unsigned char)set;
            if (set) { memcpy(out, set_cmds[k], (size_t)set_lens[k]); out += set_lens[k]; }
            else { memcpy(out, get_cmds[k], (size_t)get_lens[k]); out += get_lens[k]; }
        }
        if (send_all(fd, sbuf, (size_t)(out - sbuf))) { w->errors++; break; }
        for (int i = 0; i < batch; i++)
            if (read_reply(fd, is_set[i], rbuf, rcap, &rpos, &rlen)) { w->errors++; break; }
        w->done += batch;
    }
    clock_gettime(CLOCK_MONOTONIC, &t1);
    w->elapsed = (t1.tv_sec - t0.tv_sec) + (t1.tv_nsec - t0.tv_nsec) / 1e9;
    close(fd);
    free(sbuf); free(rbuf); free(is_set);
    return NULL;
}

int main(int argc, char **argv) {
    if (argc < 7) {
        fprintf(stderr, "usage: %s host port clients pipeline ops get|set|mixed [keyspace]\n", argv[0]);
        return 2;
    }
    const char *host = argv[1];
    int port = atoi(argv[2]);
    int clients = atoi(argv[3]);
    int pipeline = atoi(argv[4]);
    long long ops = atoll(argv[5]);
    const char *mode_s = argv[6];
    int mode = strcmp(mode_s, "set") == 0 ? 1 : (strcmp(mode_s, "mixed") == 0 ? 2 : 0);
    if (clients < 1 || clients > 64 || pipeline < 1 || pipeline > MAX_PIPE) return 2;
    memset(payload, 'a', sizeof(payload));
    for (int i = 0; i < KEYS; i++) {
        char key[32]; int klen = snprintf(key, sizeof(key), "key:%012d", i);
        get_lens[i] = snprintf(get_cmds[i], sizeof(get_cmds[i]),
            "*2\r\n$3\r\nGET\r\n$%d\r\n%s\r\n", klen, key);
        set_lens[i] = snprintf(set_cmds[i], sizeof(set_cmds[i]),
            "*3\r\n$3\r\nSET\r\n$%d\r\n%s\r\n$64\r\n", klen, key);
        memcpy(set_cmds[i] + set_lens[i], payload, VAL_LEN);
        set_lens[i] += VAL_LEN;
        memcpy(set_cmds[i] + set_lens[i], "\r\n", 2);
        set_lens[i] += 2;
    }
    Barrier barrier; barrier_init(&barrier, clients);
    Job *jobs = calloc((size_t)clients, sizeof(Job));
    pthread_t *threads = calloc((size_t)clients, sizeof(pthread_t));
    Arg *args = calloc((size_t)clients, sizeof(Arg));
    long long per = ops / clients;
    for (int i = 0; i < clients; i++) {
        jobs[i].pipeline = pipeline;
        jobs[i].ops = per + (i == 0 ? ops - per * clients : 0);
        jobs[i].mode = mode;
        jobs[i].rng = 0x9e3779b97f4a7c15ULL ^ ((uint64_t)(i + 1) * 0xbf58476d1ce4e5b9ULL);
        args[i].job = &jobs[i]; args[i].host = host; args[i].port = port; args[i].barrier = &barrier;
    }
    struct timespec wall0, wall1;
    clock_gettime(CLOCK_MONOTONIC, &wall0);
    for (int i = 0; i < clients; i++) pthread_create(&threads[i], NULL, run_thread, &args[i]);
    long long total_done = 0, total_err = 0;
    double max_elapsed = 0;
    for (int i = 0; i < clients; i++) {
        pthread_join(threads[i], NULL);
        total_done += jobs[i].done;
        total_err += jobs[i].errors;
        if (jobs[i].elapsed > max_elapsed) max_elapsed = jobs[i].elapsed;
    }
    clock_gettime(CLOCK_MONOTONIC, &wall1);
    double wall = (wall1.tv_sec - wall0.tv_sec) + (wall1.tv_nsec - wall0.tv_nsec) / 1e9;
    printf("{\"ops\":%lld,\"errors\":%lld,\"wall\":%.6f,\"max_elapsed\":%.6f,\"rps\":%.2f,\"per_client_rps\":%.2f}\n",
        total_done, total_err, wall, max_elapsed,
        total_done / wall, total_done / max_elapsed);
    return total_err ? 1 : 0;
}

/* Variadic C ABI shims for the Redix module host. */
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

typedef struct RedisModuleCtx RedisModuleCtx;
typedef struct RedisModuleString RedisModuleString;
typedef struct RedisModuleKey RedisModuleKey;
typedef struct RedisModuleCallReply RedisModuleCallReply;

typedef struct {
    int kind;
    const void *ptr;
    unsigned long long val;
    size_t len;
} RedixCallArg;

typedef struct {
    const void *field;
    const void *value;
} RedixHashArg;

typedef void *(*CreateStringFn)(RedisModuleCtx *, const char *, size_t);
typedef void *(*CallFn)(RedisModuleCtx *, const char *, const RedixCallArg *, size_t);
typedef int (*ReplyErrorFn)(RedisModuleCtx *, const char *);
typedef void *(*HashSetFn)(RedisModuleKey *, int, const RedixHashArg *, size_t);
typedef int (*HashGetFn)(RedisModuleKey *, int, const void **, void **, size_t);

extern void *redix_module_create_string_buf(RedisModuleCtx *, const char *, size_t);
extern void *redix_module_call_raw(RedisModuleCtx *, const char *, const RedixCallArg *, size_t);
extern int redix_module_reply_error_str(RedisModuleCtx *, const char *);
extern void redix_module_log_str(RedisModuleCtx *, const char *, const char *);
extern int redix_module_hash_set_raw(RedisModuleKey *, int, const RedixHashArg *, size_t);
extern int redix_module_hash_get_raw(RedisModuleKey *, int, const void **, void **, size_t);

static char *redix_vformat(const char *fmt, va_list ap) {
    va_list copy;
    va_copy(copy, ap);
    int n = vsnprintf(NULL, 0, fmt, copy);
    va_end(copy);
    if (n < 0) n = 0;
    char *buf = (char *)malloc((size_t)n + 1);
    if (!buf) return NULL;
    vsnprintf(buf, (size_t)n + 1, fmt, ap);
    return buf;
}

void *redix_shim_call(RedisModuleCtx *ctx, const char *cmdname, const char *fmt, ...) {
    if (!fmt) fmt = "";
    va_list ap;
    va_start(ap, fmt);
    size_t cap = strlen(fmt) + 4;
    RedixCallArg *args = (RedixCallArg *)calloc(cap, sizeof(RedixCallArg));
    size_t n = 0;
    for (const char *p = fmt; *p; p++) {
        switch (*p) {
        case 'c': {
            if (n == cap) { cap *= 2; args = (RedixCallArg *)realloc(args, cap * sizeof(RedixCallArg)); }
            args[n].kind = 0;
            args[n].ptr = va_arg(ap, const char *);
            n++;
            break;
        }
        case 's': {
            if (n == cap) { cap *= 2; args = (RedixCallArg *)realloc(args, cap * sizeof(RedixCallArg)); }
            args[n].kind = 1;
            args[n].ptr = va_arg(ap, void *);
            n++;
            break;
        }
        case 'b': {
            const void *buf = va_arg(ap, void *);
            size_t len = va_arg(ap, size_t);
            if (n >= cap) { cap = (cap + 2) * 2; args = (RedixCallArg *)realloc(args, cap * sizeof(RedixCallArg)); }
            args[n].kind = 2;
            args[n].ptr = buf;
            args[n].len = len;
            n++;
            break;
        }
        case 'l': {
            if (n == cap) { cap *= 2; args = (RedixCallArg *)realloc(args, cap * sizeof(RedixCallArg)); }
            args[n].kind = 3;
            args[n].val = (unsigned long long)va_arg(ap, long long);
            n++;
            break;
        }
        case 'v': {
            const void *v = va_arg(ap, void *);
            size_t vlen = va_arg(ap, size_t);
            if (n + vlen > cap) { cap = n + vlen + 4; args = (RedixCallArg *)realloc(args, cap * sizeof(RedixCallArg)); }
            for (size_t i = 0; i < vlen; i++) {
                args[n].kind = 1;
                args[n].ptr = ((void *const *)v)[i];
                n++;
            }
            break;
        }
        case '!': case 'A': case 'R': case '3': case '0': case 'C':
        case 'S': case 'W': case 'M': case 'E': case 'D': case 'K':
            break;
        default:
            free(args);
            va_end(ap);
            return NULL;
        }
    }
    va_end(ap);
    void *reply = redix_module_call_raw(ctx, cmdname, args, n);
    free(args);
    return reply;
}

int redix_shim_reply_error_format(RedisModuleCtx *ctx, const char *fmt, ...) {
    va_list ap;
    va_start(ap, fmt);
    char *msg = redix_vformat(fmt, ap);
    va_end(ap);
    int r = redix_module_reply_error_str(ctx, msg ? msg : "");
    free(msg);
    return r;
}

void *redix_shim_create_string_printf(RedisModuleCtx *ctx, const char *fmt, ...) {
    va_list ap;
    va_start(ap, fmt);
    char *msg = redix_vformat(fmt, ap);
    va_end(ap);
    void *s = redix_module_create_string_buf(ctx, msg ? msg : "", msg ? strlen(msg) : 0);
    free(msg);
    return s;
}

void redix_shim_log(RedisModuleCtx *ctx, const char *level, const char *fmt, ...) {
    va_list ap;
    va_start(ap, fmt);
    char *msg = redix_vformat(fmt, ap);
    va_end(ap);
    redix_module_log_str(ctx, level, msg ? msg : "");
    free(msg);
}

void redix_shim_log_io_error(void *io, const char *level, const char *fmt, ...) {
    (void)io;
    va_list ap;
    va_start(ap, fmt);
    char *msg = redix_vformat(fmt, ap);
    va_end(ap);
    redix_module_log_str(NULL, level, msg ? msg : "");
    free(msg);
}

int redix_shim_hash_set(RedisModuleKey *key, int flags, ...) {
    va_list ap;
    va_start(ap, flags);
    size_t cap = 8, n = 0;
    RedixHashArg *args = (RedixHashArg *)calloc(cap, sizeof(RedixHashArg));
    for (;;) {
        const void *field = va_arg(ap, const void *);
        if (field == NULL) break;
        const void *value = va_arg(ap, const void *);
        if (n == cap) { cap *= 2; args = (RedixHashArg *)realloc(args, cap * sizeof(RedixHashArg)); }
        args[n].field = field;
        args[n].value = value;
        n++;
    }
    va_end(ap);
    int r = redix_module_hash_set_raw(key, flags, args, n);
    free(args);
    return r;
}

int redix_shim_hash_get(RedisModuleKey *key, int flags, ...) {
    va_list ap;
    va_start(ap, flags);
    size_t cap = 8, n = 0;
    const void **fields = (const void **)calloc(cap, sizeof(void *));
    void **outs = (void **)calloc(cap, sizeof(void *));
    for (;;) {
        const void *field = va_arg(ap, const void *);
        if (field == NULL) break;
        void *out = va_arg(ap, void *);
        if (n == cap) {
            cap *= 2;
            fields = (const void **)realloc(fields, cap * sizeof(void *));
            outs = (void **)realloc(outs, cap * sizeof(void *));
        }
        fields[n] = field;
        outs[n] = out;
        n++;
    }
    va_end(ap);
    int r = redix_module_hash_get_raw(key, flags, fields, outs, n);
    free(fields);
    free(outs);
    return r;
}

int redix_shim_replicate(RedisModuleCtx *ctx, const char *cmdname, const char *fmt, ...) {
    (void)ctx;
    (void)cmdname;
    (void)fmt;
    return 0;
}

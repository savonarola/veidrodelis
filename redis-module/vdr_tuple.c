#include "redismodule.h"
#include <string.h>

/* Delimiters are whole RESP arguments. Never treat a payload as a C string. */
static int token(RedisModuleString *arg, char ch) {
    size_t n;
    const char *s = RedisModule_StringPtrLen(arg, &n);
    return n == 1 && s[0] == ch;
}

static void append_field(RedisModuleCtx *ctx, RedisModuleString *tuple,
                         RedisModuleString *arg) {
    size_t n;
    const char *s = RedisModule_StringPtrLen(arg, &n);
    RedisModule_StringAppendBuffer(ctx, tuple, "\x01", 1);
    const char *zero;
    while ((zero = memchr(s, 0, n)) != NULL) {
        size_t chunk = (size_t)(zero - s) + 1;
        RedisModule_StringAppendBuffer(ctx, tuple, s, chunk);
        RedisModule_StringAppendBuffer(ctx, tuple, "\xff", 1);
        s += chunk;
        n -= chunk;
    }
    RedisModule_StringAppendBuffer(ctx, tuple, s, n);
    RedisModule_StringAppendBuffer(ctx, tuple, "\0\0", 2);
}

/* The outer braces group one argument. Only nested tuples have delimiters
 * in the stored bytes, so a packed prefix also prefixes every extension. */
static const char *transform(RedisModuleCtx *ctx, RedisModuleString **argv,
                             int argc, RedisModuleString **out, size_t *count) {
    int depth = 0;
    RedisModuleString *tuple = NULL;
    *count = 0;
    for (int i = 1; i < argc; i++) {
        RedisModuleString *arg = argv[i];
        if (token(arg, '{')) {
            if (depth++ == 0)
                tuple = RedisModule_CreateString(ctx, "", 0);
            else
                RedisModule_StringAppendBuffer(ctx, tuple, "\x05", 1);
            continue;
        }
        if (token(arg, '}')) {
            if (!depth) return "ERR unexpected closing brace";
            if (--depth == 0)
                out[(*count)++] = tuple;
            else
                RedisModule_StringAppendBuffer(ctx, tuple, "\0", 1);
            continue;
        }
        if (token(arg, '\\')) {
            if (++i == argc) return "ERR missing argument after escape";
            arg = argv[i];
        }
        if (depth)
            append_field(ctx, tuple, arg);
        else
            out[(*count)++] = arg;
    }
    return depth ? "ERR unclosed tuple" : NULL;
}

static int execute(RedisModuleCtx *ctx, RedisModuleString **argv, int argc,
                   const char *format) {
    if (argc < 2) return RedisModule_WrongArity(ctx);
    RedisModule_AutoMemory(ctx);
    RedisModuleString **args = RedisModule_PoolAlloc(ctx, sizeof(*args) * (argc - 1));
    size_t count;
    const char *error = transform(ctx, argv, argc, args, &count);
    if (error) return RedisModule_ReplyWithError(ctx, error);
    if (!format) {
        if (count != 1 || !token(argv[1], '{'))
            return RedisModule_ReplyWithError(ctx, "ERR T.PACK expects one braced tuple");
        return RedisModule_ReplyWithString(ctx, args[0]);
    }
    const char *command = RedisModule_GetCurrentCommandName(ctx) + 2;
    RedisModuleCallReply *reply = RedisModule_Call(ctx, command, format, args, count);
    if (!reply) return RedisModule_ReplyWithError(ctx, "ERR Redis command failed");
    return RedisModule_ReplyWithCallReply(ctx, reply);
}

static int read_command(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
    return execute(ctx, argv, argc, "v0CEW");
}

static int write_command(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
    /* Check the caller's permissions on the actual keys. Propagate the
     * underlying write to AOF and replicas, including Redis rewrites. */
    return execute(ctx, argv, argc, "v0CEM!");
}

static int pack(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
    return execute(ctx, argv, argc, NULL);
}

/* Validate the whole value before emitting any part of the RESP reply. */
static int decode(RedisModuleCtx *ctx, const unsigned char *p, size_t len,
                  long *counts, char *scratch) {
    const unsigned char *end = p + len;
    int depth = 0, max_depth = 0;
    if (ctx) RedisModule_ReplyWithArray(ctx, REDISMODULE_POSTPONED_LEN);
    while (p < end) {
        unsigned char tag = *p++;
        if (tag == 0) {
            if (!depth) return -1;
            if (ctx) RedisModule_ReplySetArrayLength(ctx, counts[depth]);
            depth--;
            continue;
        }
        if (ctx) counts[depth]++;
        if (tag == 5) {
            depth++;
            if (depth > max_depth) max_depth = depth;
            if (ctx) {
                counts[depth] = 0;
                RedisModule_ReplyWithArray(ctx, REDISMODULE_POSTPONED_LEN);
            }
        } else if (tag == 1) {
            size_t n = 0;
            for (;;) {
                if (p == end) return -1;
                unsigned char byte = *p++;
                if (byte == 0) {
                    if (p == end) return -1;
                    if (*p == 0) {
                        p++;
                        break;
                    }
                    if (*p++ != 255) return -1;
                }
                if (ctx) scratch[n++] = (char)byte;
            }
            if (ctx) RedisModule_ReplyWithStringBuffer(ctx, scratch, n);
        } else {
            return -1;
        }
    }
    if (depth) return -1;
    if (ctx) RedisModule_ReplySetArrayLength(ctx, counts[0]);
    return max_depth;
}

static int unpack(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
    if (argc != 2) return RedisModule_WrongArity(ctx);
    size_t len;
    const unsigned char *p = (const unsigned char *)RedisModule_StringPtrLen(argv[1], &len);
    int depth = decode(NULL, p, len, NULL, NULL);
    if (depth < 0) return RedisModule_ReplyWithError(ctx, "ERR invalid packed tuple");
    long *counts = RedisModule_PoolAlloc(ctx, (depth + 1) * sizeof(*counts));
    counts[0] = 0;
    decode(ctx, p, len, counts, RedisModule_PoolAlloc(ctx, len + 1));
    return REDISMODULE_OK;
}

static const char *reads[] = {
    "t.get", "t.mget", "t.exists", "t.type", "t.ttl",
    "t.hget", "t.hmget", "t.hgetall", "t.hexists", "t.hkeys", "t.hvals", "t.hlen",
    "t.sismember", "t.smismember", "t.smembers", "t.scard",
    "t.zscore", "t.zmscore", "t.zrank", "t.zrevrank", "t.zrange", "t.zcard",
    "t.lindex", "t.lrange", "t.llen", "t.lpos", NULL
};

static const char *writes[] = {
    "t.set", "t.mset", "t.setnx", "t.del", "t.unlink", "t.expire", "t.persist",
    "t.hset", "t.hsetnx", "t.hdel", "t.hincrby",
    "t.sadd", "t.srem", "t.smove",
    "t.zadd", "t.zrem", "t.zincrby",
    "t.lpush", "t.rpush", "t.lpop", "t.rpop", "t.lset", "t.lrem", "t.ltrim", NULL
};

int RedisModule_OnLoad(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
    (void)argv;
    if (argc || RedisModule_Init(ctx, "vdr_tuple", 1, REDISMODULE_APIVER_1) != REDISMODULE_OK)
        return REDISMODULE_ERR;
    if (!RedisModule_GetServerVersion || RedisModule_GetServerVersion() < 0x070000)
        return REDISMODULE_ERR;
    if (RedisModule_CreateCommand(ctx, "t.pack", pack, "readonly", 0, 0, 0) ||
        RedisModule_CreateCommand(ctx, "t.unpack", unpack, "readonly", 0, 0, 0))
        return REDISMODULE_ERR;
    /* A packed key can span several arguments. Only the inner command
     * knows its key positions and can check ACLs against the packed bytes. */
    for (size_t i = 0; reads[i]; i++)
        if (RedisModule_CreateCommand(ctx, reads[i], read_command, "readonly no-cluster", 0, 0, 0))
            return REDISMODULE_ERR;
    for (size_t i = 0; writes[i]; i++)
        if (RedisModule_CreateCommand(ctx, writes[i], write_command, "write no-cluster", 0, 0, 0))
            return REDISMODULE_ERR;
    return REDISMODULE_OK;
}

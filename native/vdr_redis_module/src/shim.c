#include "redismodule.h"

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
    "t.lpush", "t.rpush", "t.lpop", "t.rpop", "t.lrem", "t.ltrim", "t.lset", NULL
};

int vdr_init(RedisModuleCtx *ctx, RedisModuleCmdFunc pack, RedisModuleCmdFunc unpack,
             RedisModuleCmdFunc read_command, RedisModuleCmdFunc write_command) {
    if (RedisModule_Init(ctx, "vdr_tuple", 1, REDISMODULE_APIVER_1) != REDISMODULE_OK ||
        !RedisModule_GetServerVersion || RedisModule_GetServerVersion() < 0x070000)
        return REDISMODULE_ERR;
    if (RedisModule_CreateCommand(ctx, "t.pack", pack, "readonly", 0, 0, 0) ||
        RedisModule_CreateCommand(ctx, "t.unpack", unpack, "readonly", 0, 0, 0))
        return REDISMODULE_ERR;
    for (size_t i = 0; reads[i]; i++)
        if (RedisModule_CreateCommand(ctx, reads[i], read_command, "readonly no-cluster", 0, 0, 0))
            return REDISMODULE_ERR;
    for (size_t i = 0; writes[i]; i++)
        if (RedisModule_CreateCommand(ctx, writes[i], write_command, "write no-cluster", 0, 0, 0))
            return REDISMODULE_ERR;
    return REDISMODULE_OK;
}

int vdr_call(RedisModuleCtx *ctx, RedisModuleString **args, size_t count, int write) {
    /* Check ACLs on the packed keys. Propagate the native write to AOF and replicas. */
    const char *name = RedisModule_GetCurrentCommandName(ctx) + 2;
    RedisModuleCallReply *reply = RedisModule_Call(ctx, name, write ? "v0CEM!" : "v0CEW", args, count);
    if (!reply) return RedisModule_ReplyWithError(ctx, "ERR Redis command failed");
    return RedisModule_ReplyWithCallReply(ctx, reply);
}

# Redis and Valkey tuple module

`vdr_tuple` adds `T.` commands that pack tuples before calling Redis. It uses
the ordered binary format of `Vdr.Tuple.pack/1`. It stores ordinary Redis
keys and values. Replicas and AOF replay receive native Redis commands.

Load the module on each server that receives `T.` commands. A replica that
only replays writes needs no module. If a replica can become the primary,
install the module there too. Elixir clients can also call `Vdr.Tuple.pack/1`
and send the packed binary through ordinary commands.

## Installation

Use Redis 7.0 or later or a compatible Valkey server. The integration tests
use Redis 7.2 and Valkey 9.2.1. The module does not support Redis Cluster.
A tuple key spans several arguments, so a cluster client cannot determine
its slot from one argument.

### Build on Linux

Install Make, a C compiler, `curl` and `sha256sum`. Build on a system
compatible with the server's CPU architecture and C library. The module
builds independently of Mix and the Rust NIFs.

```sh
git clone https://github.com/savonarola/veidrodelis.git
cd veidrodelis
make -C redis-module
```

Make downloads the Redis 7.2.5 module API header and checks its SHA-256
digest. To build offline, use `make -C redis-module REDIS_INCLUDE=/path/to/redis/src`
with a directory containing `redismodule.h`. The output is
`redis-module/build/vdr_tuple.so`.

Choose one of the following ways to load the module.

### Start a local server

From the repository root, run one command on an unused port:

```sh
redis-server --bind 127.0.0.1 --port 6379 --loadmodule "$PWD/redis-module/build/vdr_tuple.so"
# Or use Valkey:
valkey-server --bind 127.0.0.1 --port 6379 --loadmodule "$PWD/redis-module/build/vdr_tuple.so"
```

### Install on an existing service

Copy the library to a permanent location on the server. Keep it readable
by the service account and writable only by the administrator.

```sh
sudo install -D -m 0755 redis-module/build/vdr_tuple.so /usr/local/lib/redis/vdr_tuple.so
```

Add this line to the `redis.conf` or `valkey.conf` used by the service:

```text
loadmodule /usr/local/lib/redis/vdr_tuple.so
```

Restart the service during a maintenance window. Check its startup log
if it fails to load the library. To remove the module, stop clients from
using `T.` commands, remove the `loadmodule` line and restart the service.
Stored tuples remain ordinary binary data.

### Run in Docker

Mount the build directory read-only. This example exposes Redis on the
local loopback interface:

```sh
docker run --rm -p 127.0.0.1:6379:6379 \
  -v "$PWD/redis-module/build:/modules:ro" \
  redis:7.2-alpine redis-server --loadmodule /modules/vdr_tuple.so
```

For Valkey, replace `redis:7.2-alpine redis-server` with
`valkey/valkey:9.2.1-alpine valkey-server`.

### Verify the installation

In another terminal, run the following against the server. Use `valkey-cli`
for Valkey. The first command lists `vdr_tuple`. The second prints
`01 61 00 05 01 62 00 00`, the encoding of `{"a", {"b"}}`. Neither command
writes data.

```sh
redis-cli MODULE LIST
redis-cli -D '' --raw T.PACK '{' a '{' b '}' '}' | od -An -tx1
```

## Commands

In `redis-cli`, send each brace as a separate argument:

```redis
T.SET { user 123 } { alice london } NX
T.GET { user 123 }
T.HSET orders { alice 123 } { completed 2026-01-01 }
T.HGET orders { alice 123 }
T.SADD users { uk { london alice } } { uk { oxford bob } } guest
T.SISMEMBER users { uk { london alice } }
T.ZADD scores 1500 { uk london alice } 1200 { uk oxford bob }
T.RPUSH events { login { user 123 } }
```

`T.SADD` above adds two tuples and one raw member. Each outer brace group
becomes one Redis argument. `{ }` encodes an empty tuple. Outside a group,
ordinary arguments pass through unchanged. A single backslash argument
quotes the next argument literally, inside or outside groups. Use it for
literal `{`, `}` and `\` arguments. Other binaries, including `a{b` and
embedded zero bytes, need no escaping.

`T.PACK { ... }` returns one packed binary. `T.UNPACK binary` returns nested
RESP arrays. Wrappers preserve the native command's reply, including raw
binary values. Redis cannot distinguish a packed tuple from a raw binary
with the same bytes. Decode only fields you know contain tuples:

```elixir
{:ok, redis} = Redix.start_link()
Redix.command!(redis, ["T.SET", "location", "{", "uk", "{", "london", "alice", "}", "}"])
packed = Redix.command!(redis, ["GET", "location"])
{"uk", {"london", "alice"}} = Vdr.Tuple.unpack(packed)
["uk", ["london", "alice"]] = Redix.command!(redis, ["T.UNPACK", packed])
Redix.command!(redis, ["T.SADD", "tokens", "{", "\\", "{", "\\", "}", "}"])
```

Prefix each of these commands with `T.`. Preserve the native argument order
and options. The caller needs ACL permission for both the wrapper and the
underlying command on the packed keys.

| Data | Commands |
|---|---|
| Keys and strings | `SET`, `SETNX`, `MSET`, `GET`, `MGET`, `DEL`, `UNLINK`, `EXISTS`, `TYPE`, `EXPIRE`, `PERSIST`, `TTL` |
| Hashes | `HSET`, `HSETNX`, `HDEL`, `HINCRBY`, `HGET`, `HMGET`, `HGETALL`, `HEXISTS`, `HKEYS`, `HVALS`, `HLEN` |
| Sets | `SADD`, `SREM`, `SMOVE`, `SISMEMBER`, `SMISMEMBER`, `SMEMBERS`, `SCARD` |
| Sorted sets | `ZADD`, `ZREM`, `ZINCRBY`, `ZSCORE`, `ZMSCORE`, `ZRANK`, `ZREVRANK`, `ZRANGE`, `ZCARD` |
| Lists | `LPUSH`, `RPUSH`, `LPOP`, `RPOP`, `LSET`, `LREM`, `LTRIM`, `LINDEX`, `LRANGE`, `LLEN`, `LPOS` |

## Encoding

The module supports FoundationDB tuple layer byte strings and nested tuples.
Concatenate the encoded fields of the outer tuple. Start each binary with
`01`, replace each `00` byte with `00 FF`, and end the binary with `00`.
Enclose a nested tuple in `05` and `00`. All byte values here are hexadecimal.
For example, `{ a { b } }` encodes to `01 61 00 05 01 62 00 00`.

## Tests

The common ExUnit suite runs the module tests against dedicated Redis and
Valkey services. `just dc-start` builds the module and starts both services
with the rest of the test stack. They listen on loopback ports 26384 and
16384 respectively. Run just the module tests from the repository root:

```sh
just dc-start
mix test test/veidrodelis/redis_tuple_module_test.exs
```

After changing the module, rebuild and recreate the two test services:

```sh
make -C redis-module
docker compose -f test/assets/docker-compose.yml up -d --force-recreate redis-tuples valkey-tuples
```

The tests compare the packed bytes with `Vdr.Tuple` and check that
Veidrodelis receives the underlying writes through replication.

# Redis and Valkey tuple module

`vdr_tuple` adds `T.` commands that pack tuples before calling Redis. It uses
the ordered binary format of `Vdr.Tuple.pack/1`. It stores ordinary Redis
keys and values. Replicas and AOF replay receive native Redis commands.

Use this module only when a Redis or Valkey client needs to pack tuples on
the server. Kafka, MQTT and PostgreSQL callbacks can call `Vdr.Tuple.pack/1`
directly. The same tuple patterns work in scans across all stores.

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

Install stable Rust with Cargo, Make, a C compiler, `curl` and `sha256sum`.
Build on a system compatible with the server's CPU architecture and C library.
The module builds independently of Mix and runs without the BEAM.

The Redis module and the storage NIF share the Rust codec in `native/vdr_tuple`.
The module in `native/vdr_redis_module` exports `RedisModule_OnLoad` through
the C ABI. A small C shim initializes the Redis API, registers commands and
calls the variadic `RedisModule_Call` function.

```sh
git clone https://github.com/savonarola/veidrodelis.git
cd veidrodelis
make -C redis-module
```

Make downloads the Redis 7.2.5 module API header and checks its SHA-256
digest. To use a local header, run `make -C redis-module REDIS_INCLUDE=/path/to/redis/src`
with a directory containing `redismodule.h`. An offline build also requires
cached Cargo dependencies. The output is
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

Mount the build directory read-only. This example uses a glibc image and
exposes Redis on the local loopback interface. A glibc build cannot load
in a standard Alpine image.

```sh
docker run --rm -p 127.0.0.1:6379:6379 \
  -v "$PWD/redis-module/build:/modules:ro" \
  redis:7.2 redis-server --loadmodule /modules/vdr_tuple.so
```

For Valkey, replace `redis:7.2 redis-server` with
`valkey/valkey:9.2.1 valkey-server`.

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
literal `{`, `}` and `\` arguments and for fields starting with `:` inside
tuples. Binaries containing embedded braces or zero bytes need no escaping.

### Tuple elements

Inside braces, send a type marker and its value as separate arguments.
Unmarked fields are byte strings, even when they look like numbers.

```redis
T.SET { user :int 42 } { :utf8 Alice :int 30 :true } NX
T.SADD users { uk { :utf8 London :int 42 } }
T.PACK { :f32 1.5 :f64 -3.25 :null }
```

| Input | FoundationDB type | Rules |
|---|---|---|
| `123` or `:bin 123` | Byte string | Accept any bytes. |
| `:utf8 London` | Unicode string | Require valid UTF-8. Preserve embedded zeros and do no normalization. |
| `:int -42` | Integer | Use canonical decimal digits with optional minus. The magnitude must fit in 255 bytes. |
| `:f32 1.5` | Single precision | Round to 32 bits. Reject overflow. |
| `:f64 1.5` | Double precision | Accept decimal and scientific notation. |
| `:true`, `:false` | Boolean | No value argument. |
| `:null` | Null | No value argument. |
| `:uuid 550e8400-e29b-41d4-a716-446655440000` | UUID | Use 32 hex digits with the four hyphens shown. |
| `:versionstamp 000000000000000100020003` | Versionstamp | Use 24 hex digits for the 12 bytes. |
| `{ x :int 1 }` | Nested tuple | Send each brace separately. |

Both float markers accept `inf`, `-inf` and `nan`. Markers are lowercase.
A marker that takes a value consumes the next argument literally. For
example, `T.PACK { :bin :int :utf8 } }` packs the binary `:int` and the
Unicode string `}`. Outside braces, `:int` remains an ordinary argument.
The module rejects unknown markers and invalid values before issuing any write.

### Unpacking

`T.PACK { ... }` returns one packed binary. `T.UNPACK binary` returns nested
RESP arrays. Nulls become null replies. Integers within the signed 64-bit
range become integer replies. RESP3 supports booleans, doubles and big
numbers. RESP2 returns booleans as `1` or `0` and floats and large integers
as strings. UUIDs and versionstamps return lowercase hex text.

`T.UNPACK binary TYPED` returns a flat list of arguments with braces and
type markers. Use this form to preserve the distinction between binary
and UTF-8 strings or between float widths:

```elixir
bytes = Redix.command!(redis, ~w(T.PACK { user :int 42 :true }))
args = Redix.command!(redis, ["T.UNPACK", bytes, "TYPED"])
["{", "user", ":int", "42", ":true", "}"] = args
^bytes = Redix.command!(redis, ["T.PACK" | args])
```

### Unpacking command replies

Wrappers return raw bytes by default. Append `UNPACK` after the native
arguments to decode each packed tuple as a nested array. Append `UNPACK TYPED`
to return each tuple as arguments for `T.PACK`.

```redis
T.SET { user :int 42 } { :utf8 Alice :int 30 :true }
T.GET { user :int 42 } UNPACK
T.MGET { user :int 42 } missing UNPACK TYPED
T.HGETALL orders UNPACK
T.ZRANGE scores 0 -1 WITHSCORES UNPACK
T.RPOP events 3 UNPACK
```

Start `redis-cli -3` to use RESP3. The `T.GET` example above then returns
`true` for the third element. With RESP2 it returns the integer `1`.

| Commands | Decoded parts |
|---|---|
| `T.GET`, `T.MGET`, `T.SET … GET` | Values, including the previous value for `SET … GET` |
| `T.HGET`, `T.HMGET`, `T.HVALS` | Hash values |
| `T.HKEYS`, `T.HGETALL` | Fields and, for `HGETALL`, values |
| `T.SMEMBERS`, `T.ZRANGE` | Members. Scores stay unchanged. |
| `T.LINDEX`, `T.LRANGE`, `T.LPOP`, `T.RPOP` | List elements |

Missing entries stay null. Invalid tuple bytes pass through unchanged.
Any valid encoding decodes, including an empty string, which becomes an
empty tuple. Redis stores no type information to distinguish ordinary
strings from packed tuples. Use raw replies when that distinction matters.

For `T.MGET` and `T.HMGET`, a final `UNPACK` or `UNPACK TYPED` can also
name keys or fields. Quote a literal `UNPACK` with a separate backslash
argument, for example `T.MGET first \ UNPACK`.

To decode individual raw values in Elixir:

```elixir
{:ok, redis} = Redix.start_link()
Redix.command!(redis, ["T.SET", "location", "{", "uk", "{", "london", "alice", "}", "}"])
packed = Redix.command!(redis, ["GET", "location"])
{"uk", {"london", "alice"}} = Vdr.Tuple.unpack(packed)
["uk", ["london", "alice"]] = Redix.command!(redis, ["T.UNPACK", packed])
Redix.command!(redis, ["T.SADD", "tokens", "{", "\\", "{", "\\", "}", "}"])
```

### Wrapped commands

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

The module uses the same FoundationDB tuple layer encoding as `Vdr.Tuple`.
Concatenate the encoded fields of the outer tuple. Start each binary with
`01`, replace each `00` byte with `00 FF`, and end the binary with `00`.
Enclose a nested tuple in `05` and `00`. Encode null as `00` at the top
level and `00 FF` inside a nested tuple. All byte values here are hexadecimal.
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

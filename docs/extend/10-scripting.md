# Scripting and Functions

> **What you will learn:** how to run Lua inside Redix with `EVAL` and Functions, what the sandbox allows, and why scripts replay deterministically on replicas and after a crash.

Redix embeds Lua 5.1. Scripts run atomically: no other command touches the keys a script uses until it finishes.

## Scripts and effects

```mermaid
flowchart LR
    S[EVAL / FCALL] --> L[Lua VM, sandboxed]
    L -->|redis.call| O[Transaction overlay]
    O --> E[Resolved effects]
    E --> J[(Journal / AOF)]
    E --> R[Replicas]
    E --> K[Keyspace]
```

A script's writes land in an overlay first. When the script returns, the overlay becomes one set of resolved effects that goes to disk, to replicas, and into the keyspace together. Replicas and recovery apply those effects; they never run the script again. A script that reads the clock or generates an ID therefore gives the same result everywhere.

## `EVAL` and `EVALSHA`

```sh
redis-cli -p 6380 EVAL "return redis.call('SET', KEYS[1], ARGV[1])" 1 greeting hello
```

Cache a script once and call it by hash:

```sh
sha=$(redis-cli -p 6380 SCRIPT LOAD "return redis.call('INCRBY', KEYS[1], ARGV[1])")
redis-cli -p 6380 EVALSHA "$sha" 1 counter 5
redis-cli -p 6380 SCRIPT EXISTS "$sha"
redis-cli -p 6380 SCRIPT FLUSH
```

### Example: a rate limiter

```lua
-- KEYS[1] = bucket key, ARGV[1] = limit, ARGV[2] = window in ms
local current = redis.call('INCR', KEYS[1])
if current == 1 then
  redis.call('PEXPIRE', KEYS[1], ARGV[2])
end
if current > tonumber(ARGV[1]) then
  return redis.error_reply('RATE_LIMITED')
end
return current
```

```sh
redis-cli -p 6380 EVAL "$(cat ratelimit.lua)" 1 rl:user:42 100 60000
```

## The sandbox

| Available | Notes |
|---|---|
| `redis.call`, `redis.pcall` | `call` raises on error; `pcall` returns the error as a value. |
| `redis.sha1hex`, `redis.error_reply`, `redis.status_reply` | Helpers. |
| `cjson`, `cmsgpack` | JSON and MessagePack. |
| `bit`, `struct` | Bit operations and binary packing. |
| `os.clock` | CPU time only. No other `os` or `io` functions. |

Globals are locked. Scripts run under time, instruction, and memory limits; the time limit is configured with `lua-time-limit` (default 5000 ms, runtime-adjustable with `CONFIG SET lua-time-limit`). `SCRIPT KILL` stops a script that has not written yet; once it has written, it must finish so that its effects stay atomic. `redis.set_repl()` controls whether script writes propagate to AOF and replicas.

Replies convert between Lua and RESP2 or RESP3, including maps, sets, booleans, doubles, big numbers, verbatim strings, and attributes.

## Functions

Functions are named, persistent libraries. They survive restarts, travel in RDB snapshots, and replicate.

```lua
#!lua name=accounts

local function transfer(keys, args)
  local amount = tonumber(args[1])
  local from = tonumber(redis.call('GET', keys[1]) or '0')
  if from < amount then
    return redis.error_reply('INSUFFICIENT_FUNDS')
  end
  redis.call('DECRBY', keys[1], amount)
  redis.call('INCRBY', keys[2], amount)
  return redis.status_reply('OK')
end

local function balance(keys, args)
  return redis.call('GET', keys[1])
end

redis.register_function('transfer', transfer)
redis.register_function{
  function_name = 'balance',
  callback = balance,
  flags = { 'no-writes' },
}
```

```sh
redis-cli -p 6380 -x FUNCTION LOAD REPLACE < accounts.lua
redis-cli -p 6380 FCALL transfer 2 '{acct}:alice' '{acct}:bob' 25
redis-cli -p 6380 FCALL_RO balance 1 '{acct}:bob'
redis-cli -p 6380 FUNCTION LIST WITHCODE
redis-cli -p 6380 FUNCTION STATS
```

- `FCALL_RO` and the `no-writes` flag reject any write with a read-only error.
- `FUNCTION DUMP` and `FUNCTION RESTORE` move libraries between servers as a payload.
- `FUNCTION DELETE <library>` and `FUNCTION FLUSH` remove them.

## Scripts in transactions and clusters

- Inside `MULTI`/`EXEC`, scripts share the transaction's single clock reading and its shard locks.
- Every `redis.call` runs with the caller's ACL user. A script cannot do what its caller is not allowed to do.
- In cluster mode, all `KEYS` must hash to one slot. Declare every key in `KEYS`; use hash tags such as `{acct}` to keep related keys together.

---

Previous: [ACL v2 and TLS](../operate/09-security.md) · Next: [C modules](11-modules.md) · [All guides](../README.md)

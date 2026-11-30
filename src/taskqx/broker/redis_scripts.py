"""具名 Redis Lua 脚本；调用方的 key/arg 布局由相邻测试固定。"""


def _lua_xack_del_if_present(stream_expr: str, group_expr: str, entry_expr: str) -> str:
    return (
        f"if {entry_expr} and {entry_expr} ~= '' then "
        f"redis.call('XACK', {stream_expr}, {group_expr}, {entry_expr}); "
        f"redis.call('XDEL', {stream_expr}, {entry_expr}) end"
    )


def _lua_add_priority_member(msg_expr: str, prio_key_expr: str, id_expr: str) -> str:
    return (
        f"local prio_member = redis.call('HGET', {msg_expr}, 'priority_member')\n"
        f"if not prio_member or prio_member == '' then "
        f"prio_member = 'b:00000000000000000000:0000000000000000:' .. {id_expr}; "
        f"redis.call('HSET', {msg_expr}, 'priority_member', prio_member) end\n"
        f"redis.call('ZADD', {prio_key_expr}, 0, prio_member)"
    )


def _lua_remove_priority_member(msg_expr: str, prio_key_expr: str) -> str:
    return (
        f"local prio_member = redis.call('HGET', {msg_expr}, 'priority_member')\n"
        f"if prio_member and prio_member ~= '' then "
        f"redis.call('ZREM', {prio_key_expr}, prio_member) end"
    )


def _lua_make_priority_member(
    meta_expr: str, sort_key_expr: str, id_expr: str
) -> str:
    return (
        f"local seq = redis.call('HINCRBY', {meta_expr}, 'priority_seq', 1)\n"
        f"local prio_member = {sort_key_expr} .. ':' .. string.format('%016d', seq) .. ':' .. {id_expr}"
    )


BATCH_SUBMIT = """
local count = tonumber(ARGV[1]); local output = {}
local seen_dedup = {}; local base_backlog = {}; local added_backlog = {}
for index = 0, count - 1 do
  local key = index * 10; local arg = 2 + index * 19
  local duplicate = false
  if ARGV[arg] ~= '' then
    if seen_dedup[KEYS[key + 1]] or redis.call('GET', KEYS[key + 1]) then
      duplicate = true
    else
      seen_dedup[KEYS[key + 1]] = true
    end
  end
  if not duplicate then
    local max_q = tonumber(ARGV[arg + 15] or '0')
    if max_q and max_q > 0 and (ARGV[arg + 5] == 'ready' or ARGV[arg + 5] == 'delayed') then
      local qkey = KEYS[key + 7]
      local current_base = base_backlog[qkey]
      if current_base == nil then
        current_base = redis.call('ZCARD', KEYS[key + 7]) + redis.call('ZCARD', KEYS[key + 8])
        base_backlog[qkey] = current_base
      end
      local delta = (added_backlog[qkey] or 0) + 1
      if current_base + delta > max_q then
        return {-1, ARGV[arg + 4], max_q, current_base}
      end
      added_backlog[qkey] = delta
    end
  end
end
for index = 0, count - 1 do
  local key = index * 10; local arg = 2 + index * 19
  local duplicate = false
  if ARGV[arg] ~= '' then
    local old = redis.call('GET', KEYS[key + 1])
    if old then
      table.insert(output, 0); table.insert(output, old); table.insert(output, redis.call('PTTL', KEYS[key + 1])); table.insert(output, '')
      duplicate = true
    else
      redis.call('SET', KEYS[key + 1], ARGV[arg + 1], 'PX', ARGV[arg + 2])
    end
  end
  if not duplicate then
    local entry = ''
    local seq = redis.call('HINCRBY', KEYS[key + 10], 'priority_seq', 1)
    local prio_member = ARGV[arg + 17] .. ':' .. string.format('%016d', seq) .. ':' .. ARGV[arg + 1]
    if ARGV[arg + 5] == 'ready' then
      entry = redis.call('XADD', KEYS[key + 3], '*', 'message_id', ARGV[arg + 1], 'envelope', ARGV[arg + 3])
      redis.call('ZADD', KEYS[key + 7], ARGV[arg + 11], ARGV[arg + 1])
      redis.call('ZADD', KEYS[key + 9], 0, prio_member)
    end
    redis.call('HSET', KEYS[key + 2], 'envelope', ARGV[arg + 3], 'queue', ARGV[arg + 4], 'status', ARGV[arg + 5], 'entry_id', entry, 'attempt', '0', 'max_attempts', ARGV[arg + 6], 'created_at', ARGV[arg + 7], 'expires_at', ARGV[arg + 8], 'serializer_name', ARGV[arg + 9], 'serializer_version', ARGV[arg + 10], 'available_at', ARGV[arg + 12], 'workflow_id', ARGV[arg + 13], 'parent_id', ARGV[arg + 14], 'priority', ARGV[arg + 16], 'priority_member', prio_member, 'rate_limit_key', ARGV[arg + 18])
    if ARGV[arg + 5] == 'delayed' then redis.call('ZADD', KEYS[key + 8], ARGV[arg + 12], ARGV[arg + 1]) end
    if ARGV[arg + 5] == 'expired' then redis.call('HSET', KEYS[key + 2], 'expired_at', ARGV[arg + 7], 'status_at_expiry', 'ready', 'last_delivery_id', ''); redis.call('LPUSH', KEYS[key + 5], ARGV[arg + 1]) end
    if (ARGV[arg + 5] == 'ready' or ARGV[arg + 5] == 'delayed') and ARGV[arg + 8] ~= '0' then redis.call('ZADD', KEYS[key + 4], ARGV[arg + 8], ARGV[arg + 1]) end
    redis.call('HINCRBY', KEYS[key + 6], 'submitted_total', 1)
    table.insert(output, 1); table.insert(output, ARGV[arg + 1]); table.insert(output, ARGV[arg + 2]); table.insert(output, entry)
  end
end
return output
"""

# Replay scripts move the message hash to the target queue and update the global
# lookup index. They require one source and one target queue keyspace.
REPLAY_DEAD_LETTER = f"""
if ARGV[7] == '0' and KEYS[7] ~= '' and KEYS[7] ~= KEYS[1] then local current = redis.call('GET', KEYS[7]); if current and current ~= ARGV[1] then return -1 end end
local fields = redis.call('HGETALL', KEYS[1])
if #fields == 0 or redis.call('LREM', KEYS[2], 1, ARGV[1]) == 0 then return 0 end
if ARGV[7] == '0' then if KEYS[6] ~= '' and KEYS[6] ~= KEYS[1] and redis.call('GET', KEYS[6]) == ARGV[1] then redis.call('DEL', KEYS[6]) end; if KEYS[7] ~= '' and KEYS[7] ~= KEYS[1] then redis.call('SET', KEYS[7], ARGV[1], 'PX', ARGV[8]) end end
if KEYS[8] ~= KEYS[1] then redis.call('HSET', KEYS[8], unpack(fields)); redis.call('DEL', KEYS[1]) end
{_lua_make_priority_member("KEYS[12]", "ARGV[10]", "ARGV[1]")}
local entry = redis.call('XADD', KEYS[3], '*', 'message_id', ARGV[1], 'envelope', ARGV[2])
redis.call('HSET', KEYS[8], 'envelope', ARGV[2], 'queue', ARGV[3], 'status', 'ready', 'entry_id', entry, 'attempt', ARGV[4], 'last_action', 'replayed', 'priority', ARGV[9], 'priority_member', prio_member)
redis.call('HDEL', KEYS[8], 'cleanup_at'); redis.call('PERSIST', KEYS[8])
if KEYS[10] and KEYS[10] ~= '' then redis.call('ZREM', KEYS[10], ARGV[1]) end
if KEYS[9] ~= '' and KEYS[9] ~= KEYS[1] then redis.call('HSET', KEYS[9], ARGV[1], ARGV[3]) end
if ARGV[5] ~= '0' then redis.call('ZADD', KEYS[4], ARGV[5], ARGV[1]) end
redis.call('ZADD', KEYS[5], ARGV[6], ARGV[1]); redis.call('ZADD', KEYS[11], 0, prio_member); return 1
"""

REPLAY_EXPIRED = f"""
if ARGV[5] == '0' and KEYS[7] ~= '' and KEYS[7] ~= KEYS[1] then local current = redis.call('GET', KEYS[7]); if current and current ~= ARGV[1] then return -1 end end
local fields = redis.call('HGETALL', KEYS[1])
if #fields == 0 or redis.call('LREM', KEYS[2], 1, ARGV[1]) == 0 then return 0 end
if ARGV[5] == '0' then if KEYS[6] ~= '' and KEYS[6] ~= KEYS[1] and redis.call('GET', KEYS[6]) == ARGV[1] then redis.call('DEL', KEYS[6]) end; if KEYS[7] ~= '' and KEYS[7] ~= KEYS[1] then redis.call('SET', KEYS[7], ARGV[1], 'PX', ARGV[6]) end end
if KEYS[8] ~= KEYS[1] then redis.call('HSET', KEYS[8], unpack(fields)); redis.call('DEL', KEYS[1]) end
{_lua_make_priority_member("KEYS[12]", "ARGV[9]", "ARGV[1]")}
local entry = redis.call('XADD', KEYS[3], '*', 'message_id', ARGV[1], 'envelope', ARGV[2])
redis.call('HSET', KEYS[8], 'envelope', ARGV[2], 'queue', ARGV[7], 'status', 'ready', 'entry_id', entry, 'expires_at', ARGV[3], 'last_action', 'replayed', 'priority', ARGV[8], 'priority_member', prio_member)
redis.call('HDEL', KEYS[8], 'cleanup_at'); redis.call('PERSIST', KEYS[8])
if KEYS[10] and KEYS[10] ~= '' then redis.call('ZREM', KEYS[10], ARGV[1]) end
if KEYS[9] ~= '' and KEYS[9] ~= KEYS[1] then redis.call('HSET', KEYS[9], ARGV[1], ARGV[7]) end
if ARGV[3] ~= '0' then redis.call('ZADD', KEYS[4], ARGV[3], ARGV[1]) end
redis.call('ZADD', KEYS[5], ARGV[4], ARGV[1]); redis.call('ZADD', KEYS[11], 0, prio_member); return 1
"""

PEL_RECOVER = """
if redis.call('HGET', KEYS[1], 'status') ~= 'ready' or redis.call('HGET', KEYS[1], 'entry_id') ~= ARGV[2] then return 0 end
redis.call('XACK', KEYS[2], ARGV[1], ARGV[2]); redis.call('XDEL', KEYS[2], ARGV[2])
local next_entry = redis.call('XADD', KEYS[2], '*', 'message_id', ARGV[3], 'envelope', redis.call('HGET', KEYS[1], 'envelope'))
redis.call('HSET', KEYS[1], 'entry_id', next_entry, 'last_action', 'pel_recovered')
redis.call('HINCRBY', KEYS[3], 'reclaimed_total', 1); return 1
"""

# Batch PEL recovery for uncommitted XREADGROUP entries.
# KEYS: stream, stats, *message_keys
# ARGV: group, entry_1, message_id_1, ...
PEL_RECOVER_BATCH = """
local group = ARGV[1]
local output = {}
for i = 1, (#KEYS - 2) do
  local msg_key = KEYS[2 + i]
  local entry_id = ARGV[2 * i]
  local msg_id = ARGV[2 * i + 1]
  local code = 0
  if redis.call('HGET', msg_key, 'status') == 'ready' and redis.call('HGET', msg_key, 'entry_id') == entry_id then
    redis.call('XACK', KEYS[1], group, entry_id)
    redis.call('XDEL', KEYS[1], entry_id)
    local next_entry = redis.call('XADD', KEYS[1], '*', 'message_id', msg_id, 'envelope', redis.call('HGET', msg_key, 'envelope'))
    redis.call('HSET', msg_key, 'entry_id', next_entry, 'last_action', 'pel_recovered')
    redis.call('HINCRBY', KEYS[2], 'reclaimed_total', 1)
    code = 1
  end
  table.insert(output, code)
end
return output
"""

CLAIM = """
local function parse_prio_id(m)
  local p1 = string.find(m, ':', 1, true)
  local p2 = p1 and string.find(m, ':', p1 + 1, true)
  local p3 = p2 and string.find(m, ':', p2 + 1, true)
  if p3 then return string.sub(m, p3 + 1) end
  return m
end
local function next_top(zkey)
  local items = redis.call('ZRANGE', zkey, 0, 0)
  if #items > 0 then return parse_prio_id(items[1]), items[1] end
  return '', ''
end
local function requeue_trigger()
  local next_entry = redis.call('XADD', KEYS[5], '*', 'message_id', ARGV[10], 'envelope', redis.call('HGET', KEYS[9], 'envelope'))
  redis.call('HSET', KEYS[9], 'entry_id', next_entry)
  return next_entry
end
local trig_state = redis.call('HGET', KEYS[9], 'status')
local trig_entry = redis.call('HGET', KEYS[9], 'entry_id')
if trig_state ~= 'ready' or trig_entry ~= ARGV[8] then
  redis.call('XACK', KEYS[5], ARGV[7], ARGV[8]); redis.call('XDEL', KEYS[5], ARGV[8]); return {0, '', ''}
end
if KEYS[8] and redis.call('HGET', KEYS[8], 'paused') == '1' then
  redis.call('XACK', KEYS[5], ARGV[7], ARGV[8]); redis.call('XDEL', KEYS[5], ARGV[8])
  requeue_trigger()
  return {-2, '', ''}
end
local top_id, top_member = next_top(KEYS[10])
if (top_id ~= '' and top_id ~= ARGV[2]) or (top_id == '' and ARGV[2] ~= ARGV[10]) then
  redis.call('XACK', KEYS[5], ARGV[7], ARGV[8]); redis.call('XDEL', KEYS[5], ARGV[8])
  return {-3, requeue_trigger(), top_id}
end
if redis.call('HGET', KEYS[1], 'status') ~= 'ready' then
  if top_member ~= '' then redis.call('ZREM', KEYS[10], top_member) end
  local new_top = next_top(KEYS[10])
  redis.call('XACK', KEYS[5], ARGV[7], ARGV[8]); redis.call('XDEL', KEYS[5], ARGV[8])
  return {-3, requeue_trigger(), new_top}
end
local expires = tonumber(redis.call('HGET', KEYS[1], 'expires_at') or '0')
local prio_member = redis.call('HGET', KEYS[1], 'priority_member')
if expires > 0 and expires <= tonumber(ARGV[1]) then
  local target_entry = redis.call('HGET', KEYS[1], 'entry_id')
  redis.call('HSET', KEYS[1], 'status', 'expired', 'entry_id', '', 'last_action', 'expired', 'expired_at', ARGV[1], 'status_at_expiry', 'ready')
  redis.call('XACK', KEYS[5], ARGV[7], ARGV[8]); redis.call('XDEL', KEYS[5], ARGV[8])
  if ARGV[2] ~= ARGV[10] and target_entry and target_entry ~= '' then
    redis.call('XACK', KEYS[5], ARGV[7], target_entry); redis.call('XDEL', KEYS[5], target_entry)
  end
  redis.call('LPUSH', KEYS[3], ARGV[2]); redis.call('ZREM', KEYS[4], ARGV[2]); redis.call('ZREM', KEYS[6], ARGV[2])
  if prio_member and prio_member ~= '' then redis.call('ZREM', KEYS[10], prio_member) end
  if top_member ~= '' and top_id == ARGV[2] then redis.call('ZREM', KEYS[10], top_member) end
  local exp_ttl = tonumber(ARGV[9] or '-1')
  if exp_ttl and exp_ttl >= 0 then local cleanup_at = tonumber(ARGV[1]) + exp_ttl; redis.call('HSET', KEYS[1], 'cleanup_at', cleanup_at); redis.call('ZADD', KEYS[7], cleanup_at, ARGV[2]) end
  if ARGV[2] ~= ARGV[10] then
    local next_entry = requeue_trigger()
    local new_top = next_top(KEYS[10])
    return {-1, next_entry, new_top}
  end
  return {-1, '', ''}
end
local target_entry = redis.call('HGET', KEYS[1], 'entry_id')
local throttled_reason = ''
local defer_until_str = ''
local bucket_key = ''
local new_tokens_str = ''
local max_conc = tonumber(ARGV[11] or '0')
local rps = tonumber(ARGV[12] or '0')
local burst = tonumber(ARGV[13] or '0')
if (max_conc and max_conc > 0) or (rps and rps > 0 and burst and burst > 0) then
  local t = redis.call('TIME')
  local t_sec = tonumber(t[1])
  local t_usec = tonumber(t[2])
  local wait_us = 0
  if max_conc and max_conc > 0 and redis.call('ZCARD', KEYS[2]) >= max_conc then
    throttled_reason = 'max_concurrency'
    local defer_s = tonumber(ARGV[14] or '0.02') or 0.02
    wait_us = math.max(1, math.ceil(defer_s * 1000000 - 1e-9))
  elseif rps and rps > 0 and burst and burst > 0 then
    local rkey = redis.call('HGET', KEYS[1], 'rate_limit_key')
    if rkey and rkey ~= '' then
      bucket_key = 'k:' .. rkey
    else
      bucket_key = '__queue__'
    end
    local raw_bucket = redis.call('HGET', KEYS[12], bucket_key)
    local tokens = burst
    local elapsed = 0
    if raw_bucket and raw_bucket ~= '' then
      local p1 = string.find(raw_bucket, ':', 1, true)
      local p2 = p1 and string.find(raw_bucket, ':', p1 + 1, true)
      if p1 and p2 then
        tokens = tonumber(string.sub(raw_bucket, 1, p1 - 1)) or burst
        local prev_sec = tonumber(string.sub(raw_bucket, p1 + 1, p2 - 1)) or t_sec
        local prev_usec = tonumber(string.sub(raw_bucket, p2 + 1)) or t_usec
        elapsed = (t_sec - prev_sec) + (t_usec - prev_usec) / 1000000
        if elapsed < 0 then elapsed = 0 end
      end
    end
    local refilled = math.min(burst, tokens + elapsed * rps)
    if refilled < 1.0 - 1e-12 then
      throttled_reason = 'rate_limit'
      local raw_wait = (1.0 - refilled) / rps
      wait_us = math.max(1, math.ceil(raw_wait * 1000000 - 1e-9))
    else
      local remaining = math.max(0.0, refilled - 1.0)
      new_tokens_str = string.format('%.17g:%s:%s', remaining, t[1], t[2])
    end
  end
  if throttled_reason ~= '' then
    local total_us = t_usec + wait_us
    local add_sec = math.floor(total_us / 1000000)
    local rem_usec = total_us - add_sec * 1000000
    defer_until_str = string.format('%.0f.%06.0f', t_sec + add_sec, rem_usec)
    redis.call('XACK', KEYS[5], ARGV[7], ARGV[8]); redis.call('XDEL', KEYS[5], ARGV[8])
    if ARGV[2] ~= ARGV[10] and target_entry and target_entry ~= '' then
      redis.call('XACK', KEYS[5], ARGV[7], target_entry); redis.call('XDEL', KEYS[5], target_entry)
    end
    redis.call('ZREM', KEYS[6], ARGV[2])
    if prio_member and prio_member ~= '' then redis.call('ZREM', KEYS[10], prio_member) end
    if top_member ~= '' and top_id == ARGV[2] then redis.call('ZREM', KEYS[10], top_member) end
    redis.call('ZADD', KEYS[11], defer_until_str, ARGV[2])
    redis.call('HSET', KEYS[1], 'status', 'delayed', 'entry_id', '', 'available_at', defer_until_str, 'last_action', 'rate_limited', 'last_reason', throttled_reason)
    if ARGV[2] ~= ARGV[10] then
      local next_entry = requeue_trigger()
      local new_top = next_top(KEYS[10])
      return {-4, next_entry, new_top, throttled_reason, ARGV[2]}
    end
    local new_top = next_top(KEYS[10])
    return {-4, '', new_top, throttled_reason, ARGV[2]}
  end
end
redis.call('XACK', KEYS[5], ARGV[7], ARGV[8]); redis.call('XDEL', KEYS[5], ARGV[8])
if ARGV[2] ~= ARGV[10] then
  if target_entry and target_entry ~= '' then
    redis.call('XACK', KEYS[5], ARGV[7], target_entry); redis.call('XDEL', KEYS[5], target_entry)
  end
  requeue_trigger()
end
if new_tokens_str ~= '' then
  redis.call('HSET', KEYS[12], bucket_key, new_tokens_str)
end
local attempt = redis.call('HINCRBY', KEYS[1], 'attempt', 1)
redis.call('HSET', KEYS[1], 'status', 'leased', 'consumer_id', ARGV[3], 'delivery_id', ARGV[4], 'lease_token', ARGV[5], 'claimed_at', ARGV[1], 'lease_until', ARGV[6], 'last_action', '', 'entry_id', '')
redis.call('ZADD', KEYS[2], ARGV[6], ARGV[2]); redis.call('ZREM', KEYS[6], ARGV[2])
if prio_member and prio_member ~= '' then redis.call('ZREM', KEYS[10], prio_member) end
if top_member ~= '' and top_id == ARGV[2] then redis.call('ZREM', KEYS[10], top_member) end
return {attempt, '', ''}
"""

EXTEND_LEASE = f"""
local time = redis.call('TIME'); local now = tonumber(time[1]) + tonumber(time[2]) / 1000000
if redis.call('HGET', KEYS[1], 'status') ~= 'leased' or redis.call('HGET', KEYS[1], 'delivery_id') ~= ARGV[1] or redis.call('HGET', KEYS[1], 'lease_token') ~= ARGV[2] or tonumber(redis.call('HGET', KEYS[1], 'lease_until') or '0') <= now then return 0 end
local expires = tonumber(redis.call('HGET', KEYS[1], 'expires_at') or '0')
if expires > 0 and expires <= now then
  local entry = redis.call('HGET', KEYS[1], 'entry_id'); {_lua_xack_del_if_present("KEYS[3]", "ARGV[5]", "entry")}
  redis.call('HSET', KEYS[1], 'status', 'expired', 'entry_id', '', 'last_action', 'expired', 'expired_at', now, 'status_at_expiry', 'leased', 'last_delivery_id', ARGV[1]); redis.call('HDEL', KEYS[1], 'consumer_id', 'delivery_id', 'lease_token', 'claimed_at', 'lease_until')
  redis.call('ZREM', KEYS[2], ARGV[4]); redis.call('ZREM', KEYS[4], ARGV[4]); redis.call('LPUSH', KEYS[5], ARGV[4])
  local exp_ttl = tonumber(ARGV[6] or '-1')
  if exp_ttl and exp_ttl >= 0 then local cleanup_at = now + exp_ttl; redis.call('HSET', KEYS[1], 'cleanup_at', cleanup_at); redis.call('ZADD', KEYS[6], cleanup_at, ARGV[4]) end
  return -1
end
redis.call('HSET', KEYS[1], 'lease_until', ARGV[3]); redis.call('ZADD', KEYS[2], ARGV[3], ARGV[4]); return 1
"""

# KEYS: message, leases, expiry, stream, eq, stats, dlq, ready, delayed, retention,
# cleanup:acked, cleanup:expired, cleanup:dead_lettered, priority, message_index.
# ARGV: action, delivery_id, token, now, message_id, reason, error_type, group,
# retry_available_at, requested_max_attempts, ack_tombstone_ttl,
# acked_cleanup_ttl, expired_cleanup_ttl, dead_lettered_cleanup_ttl.
FINISH = f"""
local status = redis.call('HGET', KEYS[1], 'status'); local current = redis.call('HGET', KEYS[1], 'delivery_id')
if status ~= 'leased' then if redis.call('HGET', KEYS[1], 'last_delivery_id') == ARGV[2] and redis.call('HGET', KEYS[1], 'last_action') == ARGV[1] then return 2 end; return 0 end
if current ~= ARGV[2] or redis.call('HGET', KEYS[1], 'lease_token') ~= ARGV[3] or tonumber(redis.call('HGET', KEYS[1], 'lease_until') or '0') <= tonumber(ARGV[4]) then return 0 end
local entry = redis.call('HGET', KEYS[1], 'entry_id'); local expires = tonumber(redis.call('HGET', KEYS[1], 'expires_at') or '0')
if expires > 0 and expires <= tonumber(ARGV[4]) then
  redis.call('HSET', KEYS[1], 'status', 'expired', 'entry_id', '', 'last_action', 'expired', 'expired_at', ARGV[4], 'status_at_expiry', 'leased', 'last_delivery_id', ARGV[2]); redis.call('HDEL', KEYS[1], 'consumer_id', 'delivery_id', 'lease_token', 'claimed_at', 'lease_until')
  {_lua_xack_del_if_present("KEYS[4]", "ARGV[8]", "entry")}; redis.call('ZREM', KEYS[2], ARGV[5]); redis.call('ZREM', KEYS[3], ARGV[5]); redis.call('ZREM', KEYS[8], ARGV[5]); redis.call('ZREM', KEYS[9], ARGV[5]); redis.call('LPUSH', KEYS[5], ARGV[5])
  {_lua_remove_priority_member("KEYS[1]", "KEYS[14]")}
  local exp_ttl = tonumber(ARGV[13] or '-1')
  if exp_ttl and exp_ttl >= 0 then local cleanup_at = tonumber(ARGV[4]) + exp_ttl; redis.call('HSET', KEYS[1], 'cleanup_at', cleanup_at); redis.call('ZADD', KEYS[12], cleanup_at, ARGV[5]) end
  return 3
end
local attempt = tonumber(redis.call('HGET', KEYS[1], 'attempt')); local stored_max = tonumber(redis.call('HGET', KEYS[1], 'max_attempts')); local requested_max = tonumber(ARGV[10]); local max_attempts = (requested_max > 0 and math.min(stored_max, requested_max)) or stored_max
redis.call('ZREM', KEYS[2], ARGV[5])
if ARGV[1] == 'ack' then
  {_lua_xack_del_if_present("KEYS[4]", "ARGV[8]", "entry")}; redis.call('ZREM', KEYS[3], ARGV[5])
  local ack_ttl = tonumber(ARGV[12] or '-1')
  if ack_ttl == 0 then
    redis.call('UNLINK', KEYS[1]); if KEYS[15] then redis.call('HDEL', KEYS[15], ARGV[5]) end; redis.call('ZREM', KEYS[10], ARGV[5]); redis.call('ZREM', KEYS[11], ARGV[5])
  else
    redis.call('HSET', KEYS[1], 'status', 'acked', 'entry_id', '', 'last_action', 'ack', 'last_delivery_id', ARGV[2], 'acked_at', ARGV[4]); redis.call('HDEL', KEYS[1], 'consumer_id', 'delivery_id', 'lease_token', 'claimed_at', 'lease_until')
    local tombstone_ttl = tonumber(ARGV[11])
    if ack_ttl < 0 or ack_ttl > tombstone_ttl then
      local retention_until = tonumber(ARGV[4]) + tombstone_ttl
      redis.call('HSET', KEYS[1], 'retention_until', retention_until); redis.call('ZADD', KEYS[10], retention_until, ARGV[5])
    end
    if ack_ttl > 0 then
      local cleanup_at = tonumber(ARGV[4]) + ack_ttl
      redis.call('HSET', KEYS[1], 'cleanup_at', cleanup_at); redis.call('ZADD', KEYS[11], cleanup_at, ARGV[5]); redis.call('PEXPIRE', KEYS[1], math.max(1, math.ceil(ack_ttl * 1000)))
    end
  end
  redis.call('HINCRBY', KEYS[6], 'acked_total', 1); return 4
elseif ARGV[1] == 'retry' and attempt < max_attempts then
  {_lua_xack_del_if_present("KEYS[4]", "ARGV[8]", "entry")}; local next_status = 'ready'; local new_entry = ''
  if tonumber(ARGV[9]) > 0 then
    next_status = 'delayed'; redis.call('ZADD', KEYS[9], ARGV[9], ARGV[5])
  else
    new_entry = redis.call('XADD', KEYS[4], '*', 'message_id', ARGV[5], 'envelope', redis.call('HGET', KEYS[1], 'envelope'))
    redis.call('ZADD', KEYS[8], ARGV[4], ARGV[5])
    {_lua_add_priority_member("KEYS[1]", "KEYS[14]", "ARGV[5]")}
  end
  redis.call('HSET', KEYS[1], 'status', next_status, 'entry_id', new_entry, 'available_at', ARGV[9], 'last_action', 'retry', 'last_reason', ARGV[6], 'last_delivery_id', ARGV[2]); redis.call('HDEL', KEYS[1], 'consumer_id', 'delivery_id', 'lease_token', 'claimed_at', 'lease_until'); redis.call('HINCRBY', KEYS[6], 'retried_total', 1); return 5
else
  local source = ARGV[1] == 'reject' and 'reject' or 'retry_limit'; {_lua_xack_del_if_present("KEYS[4]", "ARGV[8]", "entry")}; redis.call('HSET', KEYS[1], 'status', 'dead_lettered', 'entry_id', '', 'last_action', ARGV[1], 'last_reason', ARGV[6], 'dead_source', source, 'failed_at', ARGV[4], 'error_type', ARGV[7], 'last_delivery_id', ARGV[2]); redis.call('HDEL', KEYS[1], 'consumer_id', 'delivery_id', 'lease_token', 'claimed_at', 'lease_until'); redis.call('ZREM', KEYS[3], ARGV[5]); redis.call('LPUSH', KEYS[7], ARGV[5]); redis.call('HINCRBY', KEYS[6], 'dead_lettered_total', 1)
  local dlq_ttl = tonumber(ARGV[14] or '-1')
  if dlq_ttl and dlq_ttl >= 0 then local cleanup_at = tonumber(ARGV[4]) + dlq_ttl; redis.call('HSET', KEYS[1], 'cleanup_at', cleanup_at); redis.call('ZADD', KEYS[13], cleanup_at, ARGV[5]) end
  return 6
end
"""

# Maintenance scripts are invoked for one message at a time.  Their keys and
# argv order are fixed at RedisBroker.maintain and intentionally kept here.
DUE_DELAYED = f"""
if redis.call('HGET', KEYS[1], 'status') ~= 'delayed' then return 0 end
local available = tonumber(redis.call('HGET', KEYS[1], 'available_at') or '0'); if available == 0 or available > tonumber(ARGV[1]) then return 0 end
local expires = tonumber(redis.call('HGET', KEYS[1], 'expires_at') or '0')
if expires > 0 and expires <= tonumber(ARGV[1]) then
  redis.call('HSET', KEYS[1], 'status', 'expired', 'entry_id', '', 'last_action', 'expired', 'expired_at', ARGV[1], 'status_at_expiry', 'delayed', 'last_delivery_id', ''); redis.call('ZREM', KEYS[2], ARGV[2]); redis.call('ZREM', KEYS[3], ARGV[2]); redis.call('ZREM', KEYS[6], ARGV[2]); redis.call('LPUSH', KEYS[5], ARGV[2])
  {_lua_remove_priority_member("KEYS[1]", "KEYS[8]")}
  local exp_ttl = tonumber(ARGV[3] or '-1')
  if exp_ttl and exp_ttl >= 0 then local cleanup_at = tonumber(ARGV[1]) + exp_ttl; redis.call('HSET', KEYS[1], 'cleanup_at', cleanup_at); redis.call('ZADD', KEYS[7], cleanup_at, ARGV[2]) end
  return 2
end
local entry = redis.call('XADD', KEYS[4], '*', 'message_id', ARGV[2], 'envelope', redis.call('HGET', KEYS[1], 'envelope'))
redis.call('HSET', KEYS[1], 'status', 'ready', 'entry_id', entry, 'available_at', '', 'last_action', 'due'); redis.call('ZREM', KEYS[2], ARGV[2]); redis.call('ZADD', KEYS[3], ARGV[1], ARGV[2])
{_lua_add_priority_member("KEYS[1]", "KEYS[8]", "ARGV[2]")}
return 1
"""

EXPIRE = f"""
local status = redis.call('HGET', KEYS[1], 'status'); local expires = tonumber(redis.call('HGET', KEYS[1], 'expires_at') or '0')
if (status ~= 'ready' and status ~= 'leased' and status ~= 'delayed') or expires == 0 or expires > tonumber(ARGV[1]) then return 0 end
local entry = redis.call('HGET', KEYS[1], 'entry_id'); {_lua_xack_del_if_present("KEYS[4]", "ARGV[2]", "entry")}
redis.call('HSET', KEYS[1], 'status', 'expired', 'entry_id', '', 'last_action', 'expired', 'expired_at', ARGV[1], 'status_at_expiry', status, 'last_delivery_id', redis.call('HGET', KEYS[1], 'delivery_id') or ''); redis.call('HDEL', KEYS[1], 'consumer_id', 'delivery_id', 'lease_token', 'claimed_at', 'lease_until')
redis.call('ZREM', KEYS[2], ARGV[3]); redis.call('ZREM', KEYS[3], ARGV[3]); redis.call('ZREM', KEYS[6], ARGV[3]); redis.call('ZREM', KEYS[7], ARGV[3]); redis.call('LPUSH', KEYS[5], ARGV[3])
{_lua_remove_priority_member("KEYS[1]", "KEYS[9]")}
local exp_ttl = tonumber(ARGV[4] or '-1')
if exp_ttl and exp_ttl >= 0 then local cleanup_at = tonumber(ARGV[1]) + exp_ttl; redis.call('HSET', KEYS[1], 'cleanup_at', cleanup_at); redis.call('ZADD', KEYS[8], cleanup_at, ARGV[3]) end
return 1
"""

RECLAIM_LEASE = f"""
if redis.call('HGET', KEYS[1], 'status') ~= 'leased' or tonumber(redis.call('HGET', KEYS[1], 'lease_until') or '0') > tonumber(ARGV[1]) then return 0 end
local entry = redis.call('HGET', KEYS[1], 'entry_id'); local expires = tonumber(redis.call('HGET', KEYS[1], 'expires_at') or '0'); {_lua_xack_del_if_present("KEYS[4]", "ARGV[2]", "entry")}; redis.call('ZREM', KEYS[2], ARGV[3])
if expires > 0 and expires <= tonumber(ARGV[1]) then
  redis.call('HSET', KEYS[1], 'status', 'expired', 'entry_id', '', 'last_action', 'expired', 'expired_at', ARGV[1], 'status_at_expiry', 'leased', 'last_delivery_id', redis.call('HGET', KEYS[1], 'delivery_id') or ''); redis.call('HDEL', KEYS[1], 'consumer_id', 'delivery_id', 'lease_token', 'claimed_at', 'lease_until'); redis.call('ZREM', KEYS[3], ARGV[3]); redis.call('LPUSH', KEYS[7], ARGV[3])
  {_lua_remove_priority_member("KEYS[1]", "KEYS[11]")}
  local exp_ttl = tonumber(ARGV[4] or '-1')
  if exp_ttl and exp_ttl >= 0 then local cleanup_at = tonumber(ARGV[1]) + exp_ttl; redis.call('HSET', KEYS[1], 'cleanup_at', cleanup_at); redis.call('ZADD', KEYS[9], cleanup_at, ARGV[3]) end
  return 3
end
local attempt = tonumber(redis.call('HGET', KEYS[1], 'attempt')); local maximum = tonumber(redis.call('HGET', KEYS[1], 'max_attempts'))
if attempt >= maximum then
  redis.call('HSET', KEYS[1], 'status', 'dead_lettered', 'entry_id', '', 'dead_source', 'lease_timeout', 'failed_at', ARGV[1], 'last_action', 'lease_timeout', 'last_delivery_id', redis.call('HGET', KEYS[1], 'delivery_id') or ''); redis.call('HDEL', KEYS[1], 'consumer_id', 'delivery_id', 'lease_token', 'claimed_at', 'lease_until'); redis.call('ZREM', KEYS[3], ARGV[3]); redis.call('LPUSH', KEYS[5], ARGV[3]); redis.call('HINCRBY', KEYS[6], 'dead_lettered_total', 1)
  {_lua_remove_priority_member("KEYS[1]", "KEYS[11]")}
  local dlq_ttl = tonumber(ARGV[5] or '-1')
  if dlq_ttl and dlq_ttl >= 0 then local cleanup_at = tonumber(ARGV[1]) + dlq_ttl; redis.call('HSET', KEYS[1], 'cleanup_at', cleanup_at); redis.call('ZADD', KEYS[10], cleanup_at, ARGV[3]) end
  return 2
else
  local next_entry = redis.call('XADD', KEYS[4], '*', 'message_id', ARGV[3], 'envelope', redis.call('HGET', KEYS[1], 'envelope')); redis.call('HSET', KEYS[1], 'status', 'ready', 'entry_id', next_entry, 'last_action', 'reclaimed', 'last_delivery_id', redis.call('HGET', KEYS[1], 'delivery_id') or ''); redis.call('HDEL', KEYS[1], 'consumer_id', 'delivery_id', 'lease_token', 'claimed_at', 'lease_until'); redis.call('ZADD', KEYS[8], ARGV[1], ARGV[3]); redis.call('HINCRBY', KEYS[6], 'reclaimed_total', 1)
  {_lua_add_priority_member("KEYS[1]", "KEYS[11]", "ARGV[3]")}
end
return 1
"""

# Prune the business envelope of a due ACKED message while retaining its
# lightweight operational tombstone and global lookup index.
CLEANUP_ACKED = """
local status = redis.call('HGET', KEYS[1], 'status')
if not status then redis.call('ZREM', KEYS[2], ARGV[2]); return 0 end
if status ~= 'acked' then redis.call('ZREM', KEYS[2], ARGV[2]); return 0 end
local retention_until = tonumber(redis.call('HGET', KEYS[1], 'retention_until') or '0')
if retention_until == 0 or retention_until > tonumber(ARGV[1]) then return 0 end
redis.call('HDEL', KEYS[1], 'envelope'); redis.call('HSET', KEYS[1], 'payload_pruned', '1'); redis.call('ZREM', KEYS[2], ARGV[2]); return 1
"""

# Batch-promote due delayed messages (or expire if expires_at <= now).
# KEYS: delayed, ready, stream, eq, expiry, cleanup:expired, priority, *message_keys
# ARGV: now, expired_cleanup_ttl, *message_ids
DUE_DELAYED_BATCH = f"""
local now = tonumber(ARGV[1])
local exp_ttl = tonumber(ARGV[2] or '-1')
local output = {{}}
for i = 1, (#ARGV - 2) do
  local msg_key = KEYS[7 + i]
  local msg_id = ARGV[2 + i]
  local code = 0
  if redis.call('HGET', msg_key, 'status') == 'delayed' then
    local available = tonumber(redis.call('HGET', msg_key, 'available_at') or '0')
    if available > 0 and available <= now then
      local expires = tonumber(redis.call('HGET', msg_key, 'expires_at') or '0')
      if expires > 0 and expires <= now then
        redis.call('HSET', msg_key, 'status', 'expired', 'entry_id', '', 'last_action', 'expired', 'expired_at', ARGV[1], 'status_at_expiry', 'delayed', 'last_delivery_id', '')
        redis.call('ZREM', KEYS[1], msg_id)
        redis.call('ZREM', KEYS[2], msg_id)
        redis.call('ZREM', KEYS[5], msg_id)
        redis.call('LPUSH', KEYS[4], msg_id)
        {_lua_remove_priority_member("msg_key", "KEYS[7]")}
        if exp_ttl and exp_ttl >= 0 then
          local cleanup_at = now + exp_ttl
          redis.call('HSET', msg_key, 'cleanup_at', cleanup_at)
          redis.call('ZADD', KEYS[6], cleanup_at, msg_id)
        end
        code = 2
      else
        local entry = redis.call('XADD', KEYS[3], '*', 'message_id', msg_id, 'envelope', redis.call('HGET', msg_key, 'envelope'))
        redis.call('HSET', msg_key, 'status', 'ready', 'entry_id', entry, 'available_at', '', 'last_action', 'due')
        redis.call('ZREM', KEYS[1], msg_id)
        redis.call('ZADD', KEYS[2], ARGV[1], msg_id)
        {_lua_add_priority_member("msg_key", "KEYS[7]", "msg_id")}
        code = 1
      end
    end
  end
  table.insert(output, code)
end
return output
"""

# Batch-expire READY / LEASED / DELAYED messages whose expires_at <= now.
# KEYS: leases, expiry, stream, eq, ready, delayed, cleanup:expired, priority, *message_keys
# ARGV: now, group, expired_cleanup_ttl, *message_ids
EXPIRE_BATCH = f"""
local now = tonumber(ARGV[1])
local group = ARGV[2]
local exp_ttl = tonumber(ARGV[3] or '-1')
local output = {{}}
for i = 1, (#ARGV - 3) do
  local msg_key = KEYS[8 + i]
  local msg_id = ARGV[3 + i]
  local code = 0
  local status = redis.call('HGET', msg_key, 'status')
  local expires = tonumber(redis.call('HGET', msg_key, 'expires_at') or '0')
  if (status == 'ready' or status == 'leased' or status == 'delayed') and expires ~= 0 and expires <= now then
    local entry = redis.call('HGET', msg_key, 'entry_id')
    {_lua_xack_del_if_present("KEYS[3]", "group", "entry")}
    redis.call('HSET', msg_key, 'status', 'expired', 'entry_id', '', 'last_action', 'expired', 'expired_at', ARGV[1], 'status_at_expiry', status, 'last_delivery_id', redis.call('HGET', msg_key, 'delivery_id') or '')
    redis.call('HDEL', msg_key, 'consumer_id', 'delivery_id', 'lease_token', 'claimed_at', 'lease_until')
    redis.call('ZREM', KEYS[1], msg_id)
    redis.call('ZREM', KEYS[2], msg_id)
    redis.call('ZREM', KEYS[5], msg_id)
    redis.call('ZREM', KEYS[6], msg_id)
    redis.call('LPUSH', KEYS[4], msg_id)
    {_lua_remove_priority_member("msg_key", "KEYS[8]")}
    if exp_ttl and exp_ttl >= 0 then
      local cleanup_at = now + exp_ttl
      redis.call('HSET', msg_key, 'cleanup_at', cleanup_at)
      redis.call('ZADD', KEYS[7], cleanup_at, msg_id)
    end
    code = 1
  end
  table.insert(output, code)
end
return output
"""

# Batch-reclaim timed-out leases (expire, DLQ, or re-queue READY).
# KEYS: leases, expiry, stream, dlq, stats, eq, ready, cleanup:expired, cleanup:dead_lettered, priority, *message_keys
# ARGV: now, group, expired_cleanup_ttl, dead_lettered_cleanup_ttl, *message_ids
RECLAIM_LEASE_BATCH = f"""
local now = tonumber(ARGV[1])
local group = ARGV[2]
local exp_ttl = tonumber(ARGV[3] or '-1')
local dlq_ttl = tonumber(ARGV[4] or '-1')
local output = {{}}
for i = 1, (#ARGV - 4) do
  local msg_key = KEYS[10 + i]
  local msg_id = ARGV[4 + i]
  local code = 0
  if redis.call('HGET', msg_key, 'status') == 'leased' and tonumber(redis.call('HGET', msg_key, 'lease_until') or '0') <= now then
    local entry = redis.call('HGET', msg_key, 'entry_id')
    local expires = tonumber(redis.call('HGET', msg_key, 'expires_at') or '0')
    {_lua_xack_del_if_present("KEYS[3]", "group", "entry")}
    redis.call('ZREM', KEYS[1], msg_id)
    if expires > 0 and expires <= now then
      redis.call('HSET', msg_key, 'status', 'expired', 'entry_id', '', 'last_action', 'expired', 'expired_at', ARGV[1], 'status_at_expiry', 'leased', 'last_delivery_id', redis.call('HGET', msg_key, 'delivery_id') or '')
      redis.call('HDEL', msg_key, 'consumer_id', 'delivery_id', 'lease_token', 'claimed_at', 'lease_until')
      redis.call('ZREM', KEYS[2], msg_id)
      redis.call('LPUSH', KEYS[6], msg_id)
      {_lua_remove_priority_member("msg_key", "KEYS[10]")}
      if exp_ttl and exp_ttl >= 0 then
        local cleanup_at = now + exp_ttl
        redis.call('HSET', msg_key, 'cleanup_at', cleanup_at)
        redis.call('ZADD', KEYS[8], cleanup_at, msg_id)
      end
      code = 3
    else
      local attempt = tonumber(redis.call('HGET', msg_key, 'attempt'))
      local maximum = tonumber(redis.call('HGET', msg_key, 'max_attempts'))
      if attempt >= maximum then
        redis.call('HSET', msg_key, 'status', 'dead_lettered', 'entry_id', '', 'dead_source', 'lease_timeout', 'failed_at', ARGV[1], 'last_action', 'lease_timeout', 'last_delivery_id', redis.call('HGET', msg_key, 'delivery_id') or '')
        redis.call('HDEL', msg_key, 'consumer_id', 'delivery_id', 'lease_token', 'claimed_at', 'lease_until')
        redis.call('ZREM', KEYS[2], msg_id)
        redis.call('LPUSH', KEYS[4], msg_id)
        redis.call('HINCRBY', KEYS[5], 'dead_lettered_total', 1)
        {_lua_remove_priority_member("msg_key", "KEYS[10]")}
        if dlq_ttl and dlq_ttl >= 0 then
          local cleanup_at = now + dlq_ttl
          redis.call('HSET', msg_key, 'cleanup_at', cleanup_at)
          redis.call('ZADD', KEYS[9], cleanup_at, msg_id)
        end
        code = 2
      else
        local next_entry = redis.call('XADD', KEYS[3], '*', 'message_id', msg_id, 'envelope', redis.call('HGET', msg_key, 'envelope'))
        redis.call('HSET', msg_key, 'status', 'ready', 'entry_id', next_entry, 'last_action', 'reclaimed', 'last_delivery_id', redis.call('HGET', msg_key, 'delivery_id') or '')
        redis.call('HDEL', msg_key, 'consumer_id', 'delivery_id', 'lease_token', 'claimed_at', 'lease_until')
        redis.call('ZADD', KEYS[7], ARGV[1], msg_id)
        {_lua_add_priority_member("msg_key", "KEYS[10]", "msg_id")}
        redis.call('HINCRBY', KEYS[5], 'reclaimed_total', 1)
        code = 1
      end
    end
  end
  table.insert(output, code)
end
return output
"""

# Batch-prune business envelopes of due ACKED messages while keeping tombstones.
# KEYS: retention_zset, *message_keys
# ARGV: now, *message_ids
CLEANUP_ACKED_BATCH = """
local now = tonumber(ARGV[1])
local pruned = 0
for i = 1, (#ARGV - 1) do
  local msg_key = KEYS[1 + i]
  local msg_id = ARGV[1 + i]
  local status = redis.call('HGET', msg_key, 'status')
  if not status or status ~= 'acked' then
    redis.call('ZREM', KEYS[1], msg_id)
  else
    local retention_until = tonumber(redis.call('HGET', msg_key, 'retention_until') or '0')
    if retention_until > 0 and retention_until <= now then
      redis.call('HDEL', msg_key, 'envelope')
      redis.call('HSET', msg_key, 'payload_pruned', '1')
      redis.call('ZREM', KEYS[1], msg_id)
      pruned = pruned + 1
    end
  end
end
return pruned
"""

# Batch-remove due terminal messages (message hash via UNLINK, global lookup index,
# cleanup/retention ZSets, and tail-first DLQ/EQ list entries).
# KEYS: cleanup_zset, retention_zset, audit_list_or_empty, message_index, *message_keys
# ARGV: now, expected_status, *message_ids
CLEANUP_TERMINAL = """
local now = tonumber(ARGV[1]); local expected = ARGV[2]; local cleaned = 0
local has_audit = (expected == 'dead_lettered' or expected == 'expired') and KEYS[3] ~= '' and KEYS[3] ~= KEYS[1]
local has_index = KEYS[4] ~= '' and KEYS[4] ~= KEYS[1]
for i = 1, (#ARGV - 2) do
  local msg_key = KEYS[4 + i]; local msg_id = ARGV[2 + i]
  local status = redis.call('HGET', msg_key, 'status')
  if not status then
    if has_audit then redis.call('LREM', KEYS[3], -1, msg_id) end
    local removed_z = redis.call('ZREM', KEYS[1], msg_id)
    redis.call('ZREM', KEYS[2], msg_id)
    local removed_idx = 0
    if has_index then removed_idx = redis.call('HDEL', KEYS[4], msg_id) end
    if removed_z > 0 or removed_idx > 0 then cleaned = cleaned + 1 end
  elseif status ~= expected then
    redis.call('ZREM', KEYS[1], msg_id)
  else
    local cleanup_at = tonumber(redis.call('HGET', msg_key, 'cleanup_at') or '0')
    if cleanup_at == 0 then
      redis.call('ZREM', KEYS[1], msg_id)
    elseif cleanup_at <= now then
      if has_audit then redis.call('LREM', KEYS[3], -1, msg_id) end
      redis.call('UNLINK', msg_key)
      if has_index then redis.call('HDEL', KEYS[4], msg_id) end
      redis.call('ZREM', KEYS[1], msg_id)
      redis.call('ZREM', KEYS[2], msg_id)
      cleaned = cleaned + 1
    end
  end
end
return cleaned
"""

# Single submit: ten keys, nineteen args; arguments mirror RedisSubmissionStore.submit.
SUBMIT = f"""
if ARGV[1] ~= '' then local old = redis.call('GET', KEYS[1]); if old then return {{0, old, redis.call('PTTL', KEYS[1])}} end end
local max_q = tonumber(ARGV[16] or '0')
if max_q and max_q > 0 and (ARGV[6] == 'ready' or ARGV[6] == 'delayed') then
  local backlog = redis.call('ZCARD', KEYS[7]) + redis.call('ZCARD', KEYS[8])
  if backlog >= max_q then return {{-1, ARGV[5], max_q, backlog}} end
end
if ARGV[1] ~= '' then redis.call('SET', KEYS[1], ARGV[2], 'PX', ARGV[3]) end
{_lua_make_priority_member("KEYS[10]", "ARGV[18]", "ARGV[2]")}
local entry = ''
if ARGV[6] == 'ready' then entry = redis.call('XADD', KEYS[3], '*', 'message_id', ARGV[2], 'envelope', ARGV[4]); redis.call('ZADD', KEYS[7], ARGV[12], ARGV[2]); redis.call('ZADD', KEYS[9], 0, prio_member) end
redis.call('HSET', KEYS[2], 'envelope', ARGV[4], 'queue', ARGV[5], 'status', ARGV[6], 'entry_id', entry, 'attempt', '0', 'max_attempts', ARGV[7], 'created_at', ARGV[8], 'expires_at', ARGV[9], 'available_at', ARGV[13], 'serializer_name', ARGV[10], 'serializer_version', ARGV[11], 'workflow_id', ARGV[14], 'parent_id', ARGV[15], 'priority', ARGV[17], 'priority_member', prio_member, 'rate_limit_key', ARGV[19])
if ARGV[6] == 'delayed' then redis.call('ZADD', KEYS[8], ARGV[13], ARGV[2]) end
if ARGV[6] == 'expired' then redis.call('HSET', KEYS[2], 'expired_at', ARGV[8], 'status_at_expiry', 'ready', 'last_delivery_id', ''); redis.call('LPUSH', KEYS[5], ARGV[2]) end
if (ARGV[6] == 'ready' or ARGV[6] == 'delayed') and ARGV[9] ~= '0' then redis.call('ZADD', KEYS[4], ARGV[9], ARGV[2]) end
redis.call('HINCRBY', KEYS[6], 'submitted_total', 1); return {{1, ARGV[2], ARGV[3], entry}}
"""

# KEYS: message, stream, ready, delayed, expiry, cleanup:cancelled, priority.
# ARGV: message_id, group, now, reason, cancelled_cleanup_ttl.
CANCEL_MESSAGE = f"""
local status = redis.call('HGET', KEYS[1], 'status')
if not status then return {{0, ''}} end
if status ~= 'ready' and status ~= 'delayed' then return {{0, status}} end
local entry = redis.call('HGET', KEYS[1], 'entry_id')
{_lua_xack_del_if_present("KEYS[2]", "ARGV[2]", "entry")}
redis.call('ZREM', KEYS[3], ARGV[1]); redis.call('ZREM', KEYS[4], ARGV[1]); redis.call('ZREM', KEYS[5], ARGV[1])
{_lua_remove_priority_member("KEYS[1]", "KEYS[7]")}
redis.call('HSET', KEYS[1], 'status', 'cancelled', 'entry_id', '', 'available_at', '', 'last_action', 'cancelled', 'last_reason', ARGV[4])
redis.call('HDEL', KEYS[1], 'consumer_id', 'delivery_id', 'lease_token', 'claimed_at', 'lease_until')
local cancel_ttl = tonumber(ARGV[5] or '-1')
if cancel_ttl and cancel_ttl >= 0 then
  local cleanup_at = tonumber(ARGV[3]) + cancel_ttl
  redis.call('HSET', KEYS[1], 'cleanup_at', cleanup_at)
  redis.call('ZADD', KEYS[6], cleanup_at, ARGV[1])
else
  redis.call('HDEL', KEYS[1], 'cleanup_at')
end
return {{1, 'cancelled'}}
"""

# Atomically remove DLQ/EQ audit entries, matching main message hashes,
# cleanup/retention ZSets, and (outside Cluster mode) global message-index.
# KEYS: audit_list, cleanup_zset, retention_zset, message_index_or_sentinel, *message_keys
# ARGV: expected_status, *message_ids
DELETE_AUDIT_BATCH = """
local expected = ARGV[1]
local has_index = KEYS[4] ~= '' and KEYS[4] ~= KEYS[1]
local output = {}
for i = 1, (#ARGV - 1) do
  local msg_key = KEYS[4 + i]
  local msg_id = ARGV[1 + i]
  local code = 0
  local removed = redis.call('LREM', KEYS[1], 0, msg_id)
  if removed > 0 then
    local status = redis.call('HGET', msg_key, 'status')
    if not status then
      redis.call('ZREM', KEYS[2], msg_id)
      redis.call('ZREM', KEYS[3], msg_id)
      if has_index then redis.call('HDEL', KEYS[4], msg_id) end
      code = 3
    elseif status == expected then
      redis.call('UNLINK', msg_key)
      redis.call('ZREM', KEYS[2], msg_id)
      redis.call('ZREM', KEYS[3], msg_id)
      if has_index then redis.call('HDEL', KEYS[4], msg_id) end
      code = 2
    else
      code = 1
    end
  end
  table.insert(output, code)
end
return output
"""

# KEYS: queue_meta_hash
# ARGV: paused ('1' or '0'), updated_at
SET_QUEUE_PAUSED = """
local was = redis.call('HGET', KEYS[1], 'paused') == '1' and 1 or 0
redis.call('HSET', KEYS[1], 'paused', ARGV[1], 'updated_at', ARGV[2])
if ARGV[1] == '1' then
  return was == 0 and 1 or 0
end
return was == 1 and 1 or 0
"""

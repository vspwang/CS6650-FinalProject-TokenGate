-- Token bucket for one tenant (strategy A). Runs atomically inside Redis.
--
-- KEYS[1]  bucket hash: tokens (float, may be negative), ts (Unix ms of last refill)
-- ARGV[1]  now, Unix ms, from the gateway's clock (never Redis TIME)
-- ARGV[2]  tpm: refill rate, tokens per minute
-- ARGV[3]  burst: bucket capacity
-- ARGV[4]  op: "reserve", "reconcile" or "sync"
-- ARGV[5]  amount: reserve -> n to take; reconcile -> reserved - actual (may be negative);
--          sync -> minus a node's net usage since its last sync (strategy B)
-- ARGV[6]  sync only, optional: "1" means the usage must not take the balance below 0 (it is
--          clamped there; a balance already below 0 is left as it is). Strategy B sets it
--          for usage spent on the fixed-share fallback during a Redis outage.
--
-- reserve and reconcile return 1 if applied, 0 if a reserve was rejected (the bucket is then
-- left unchanged). sync applies the amount like reconcile and returns the new balance as a
-- string (a Lua number reply would be truncated to an integer).

local now    = tonumber(ARGV[1])
local rate   = tonumber(ARGV[2]) / 60000 -- tokens per ms
local burst  = tonumber(ARGV[3])
local op     = ARGV[4]
local amount = tonumber(ARGV[5])

local tokens, ts = burst, now
local state = redis.call('HMGET', KEYS[1], 'tokens', 'ts')
if state[1] then
  tokens = tonumber(state[1])
  ts = tonumber(state[2])
  -- Gateways' clocks may disagree slightly: never refill backwards or move ts back.
  if now > ts then
    tokens = tokens + (now - ts) * rate
    ts = now
  end
  tokens = math.min(burst, tokens)
end

if op == 'reserve' then
  if tokens < amount then
    return 0
  end
  tokens = tokens - amount
elseif op == 'reconcile' or op == 'sync' then
  local floor = nil
  if op == 'sync' and ARGV[6] == '1' then
    floor = math.min(tokens, 0)
  end
  tokens = math.min(burst, tokens + amount)
  if floor and tokens < floor then
    tokens = floor
  end
else
  return redis.error_reply('unknown op ' .. tostring(op))
end

redis.call('HSET', KEYS[1], 'tokens', string.format('%.17g', tokens), 'ts', string.format('%d', ts))
-- Once the bucket would have refilled to burst, the key is equivalent to a missing one, so
-- let it expire then (plus a minute of slack) to keep idle tenants from piling up.
redis.call('PEXPIRE', KEYS[1], math.ceil((burst - tokens) / rate) + 60000)
if op == 'sync' then
  return string.format('%.17g', tokens)
end
return 1

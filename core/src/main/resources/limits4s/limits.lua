local floor, ceil, min, max = math.floor, math.ceil, math.min, math.max
local function integer(n)
  return string.format("%.0f", n)
end

local function muldiv(a, b, d)
  if a * b < 4503599627370496 then
    local n = a * b
    local q = floor(n / d)
    return q, n - q * d
  end
  local q, r = 0, 0
  local whole, rest = floor(b / d), b % d
  while a > 0 do
    if a % 2 == 1 then
      q, r = q + whole, r + rest
      if r >= d then q, r = q + 1, r - d end
    end
    a = floor(a / 2)
    whole, rest = whole * 2, rest * 2
    if rest >= d then whole, rest = whole + 1, rest - d end
  end
  return q, r
end

local function bucket(elapsed, debt, fraction, capacity, refill, per, cost)
  debt = debt - elapsed
  if debt < 0 then debt, fraction = 0, 0 end
  local used, rest = muldiv(debt, refill, per)
  local remaining = capacity - used - ceil((rest + fraction) / per)
  local reset = debt + ceil(fraction / refill)
  local add, extra = muldiv(cost, per, refill)
  local nextDebt, nextFraction = debt + add, fraction + extra
  if nextFraction >= refill then
    nextDebt, nextFraction = nextDebt + 1, nextFraction - refill
  end
  local retry = 0
  if remaining < cost then
    local bound, tail = muldiv(capacity, per, refill)
    retry = nextDebt - bound + ceil((nextFraction - tail) / refill)
  end
  return remaining, reset, retry, nextDebt, nextFraction, nextDebt + ceil(nextFraction / refill)
end

local function window(sliding, now, last, current, previous, quota, per, cost)
  local age = floor(now / per) - floor(last / per)
  if age == 1 and sliding then
    current, previous = 0, current
  elseif age > 0 then
    current, previous = 0, 0
  end
  local left = per - now % per
  local weighted, fraction = muldiv(previous, left, per)
  local remaining = quota - current - weighted - ceil(fraction / per)
  local full = sliding and left + per or left
  local reset = current > 0 and full or (previous > 0 and left or 0)
  local retry = 0
  if remaining < cost then
    local room = quota - cost
    if not sliding then
      retry = left
    elseif current <= room then
      retry = left - muldiv(room - current, per, previous)
    else
      retry = full - muldiv(room, per, current)
    end
  end
  return remaining, reset, retry, current + cost, previous, full
end

local now = tonumber(ARGV[1])
local ttlFloor = 1
if not now then
  local t = redis.call("TIME")
  now = tonumber(t[1]) * 1000 + floor(tonumber(t[2]) / 1000)
else
  ttlFloor = 86400000
end

local function delay(n, offset)
  if n == 0 then return 0 end
  return min(n + offset, 9223372036854)
end

local allowed, rows = true, {}
for i, key in ipairs(KEYS) do
  local base = (i - 1) * 5 + 3
  local kind = ARGV[base]
  local quota, refill, per, cost = tonumber(ARGV[base + 1]), tonumber(ARGV[base + 2]), tonumber(ARGV[base + 3]), tonumber(ARGV[base + 4])
  local signature = table.concat(ARGV, ":", base, base + 3)
  local value = redis.call("GET", key)
  local last, x, y = now, 0, 0
  if value then
    local tag, stamp, first, second = string.match(value, "^([^|]+)|(%d+)|(%d+)|(%d+)$")
    if not tag then return redis.error_reply("invalid limit state") end
    if tag == signature then
      last, x, y = tonumber(stamp), tonumber(first), tonumber(second)
    end
  end
  local time = max(now, last)
  local remaining, reset, retry, a, b, full
  if kind == "t" then
    remaining, reset, retry, a, b, full = bucket(time - last, x, y, quota, refill, per, cost)
  else
    remaining, reset, retry, a, b, full = window(kind == "s", time, last, x, y, quota, per, cost)
  end
  if retry > 0 then allowed = false end
  rows[i] = {
    remaining = remaining, cost = cost, retry = delay(retry, time - now),
    reset = delay(reset, time - now), full = delay(full, time - now),
    state = table.concat({signature, integer(time), integer(a), integer(b)}, "|")
  }
end

local charge = allowed and ARGV[2] == "1"
local output = {}
for i, row in ipairs(rows) do
  if charge then
    redis.call("SET", KEYS[i], row.state, "PX", integer(max(ttlFloor, row.full)))
  end
  output[#output + 1] = charge and row.remaining - row.cost or row.remaining
  output[#output + 1] = charge and row.full or row.reset
  output[#output + 1] = row.retry
end
return output

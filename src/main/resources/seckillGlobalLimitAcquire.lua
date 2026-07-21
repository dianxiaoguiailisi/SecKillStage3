local key = KEYS[1]
local permits = tonumber(ARGV[1])
local ttlMillis = tonumber(ARGV[2])

local current = redis.call('incr', key)
if (current == 1) then
    redis.call('pexpire', key, ttlMillis)
end

if (current > permits) then
    redis.call('decr', key)
    return 0
end

return current

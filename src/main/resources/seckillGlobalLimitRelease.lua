local key = KEYS[1]

if (redis.call('exists', key) == 0) then
    return 0
end

local current = redis.call('decr', key)
if (current <= 0) then
    redis.call('del', key)
    return 0
end

return current

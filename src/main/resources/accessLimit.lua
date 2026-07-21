local ipKey = KEYS[1]
local userKey = KEYS[2]

local limit = tonumber(ARGV[1])
local ttlSeconds = tonumber(ARGV[2])

local ipCount = tonumber(redis.call('get', ipKey) or '0') or 0
local userCount = tonumber(redis.call('get', userKey) or '0') or 0

if (ipCount >= limit or userCount >= limit) then
    return 0
end

local newIpCount = redis.call('incr', ipKey)
if (newIpCount == 1) then
    redis.call('expire', ipKey, ttlSeconds)
end

local newUserCount = redis.call('incr', userKey)
if (newUserCount == 1) then
    redis.call('expire', userKey, ttlSeconds)
end

return 1

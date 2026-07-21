local bucketKey = KEYS[1]
local aliveBucketsKey = KEYS[2]
local aliveShardsKey = KEYS[3]
local metaKey = KEYS[4]
local survivorBucketsKey = KEYS[5]

local stock = tonumber(ARGV[1])
local version = tonumber(ARGV[2])
local bucketNo = ARGV[3]
local shardNo = ARGV[4]
local metaDelta = tonumber(ARGV[5] or '0') or 0
local survivorMember = shardNo .. ':' .. bucketNo

local updated = 0
local oldVersion = redis.call('hget', bucketKey, 'version')
-- 只有数据库返回版本不旧于缓存版本时才覆盖桶缓存，防止慢请求回写旧库存。
if (not oldVersion or version >= tonumber(oldVersion)) then
    redis.call('hset', bucketKey, 'stock', tostring(stock), 'version', tostring(version))
    if (stock > 0) then
        -- 桶重新有库存时，同时恢复分片内索引和整张券的全局选桶索引。
        redis.call('sadd', aliveBucketsKey, bucketNo)
        redis.call('sadd', aliveShardsKey, shardNo)
        redis.call('sadd', survivorBucketsKey, survivorMember)
    else
        -- 桶售罄后从两级索引下线；分片内没有任何桶时再下线整个分片。
        redis.call('srem', aliveBucketsKey, bucketNo)
        redis.call('srem', survivorBucketsKey, survivorMember)
        if (redis.call('scard', aliveBucketsKey) == 0) then
            redis.call('srem', aliveShardsKey, shardNo)
        end
    end
    updated = 1
end

if (metaDelta ~= 0) then
    -- Meta是入口快速筛选值。条件扣减仍在数据库完成，因此这里失败不会造成真实超卖。
    local globalStock = redis.call('hincrby', metaKey, 'stock', metaDelta)
    if (globalStock < 0) then
        redis.call('hset', metaKey, 'stock', '0')
    end
end

return updated

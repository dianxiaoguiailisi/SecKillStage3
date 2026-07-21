package com.xydp.service;

import lombok.extern.slf4j.Slf4j;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;

import javax.annotation.Resource;
import java.util.Arrays;

/**
 * 阶段三 bucket Redis 缓存刷新。
 *
 * 通过 version CAS 防止慢请求或调拨回写覆盖更新的 bucket 缓存。
 */
@Slf4j
@Service
public class SeckillStage3BucketCacheService {

    private static final DefaultRedisScript<Long> BUCKET_CACHE_UPDATE_SCRIPT;

    static {
        BUCKET_CACHE_UPDATE_SCRIPT = new DefaultRedisScript<>();
        BUCKET_CACHE_UPDATE_SCRIPT.setLocation(new ClassPathResource("seckillBucketCacheUpdate.lua"));
        BUCKET_CACHE_UPDATE_SCRIPT.setResultType(Long.class);
    }

    @Resource
    private StringRedisTemplate stringRedisTemplate;

    public boolean updateBucket(Long voucherId, int shardNo, int bucketNo, int stock, long version, int metaDelta) {
        // 一个 Lua 原子维护五类派生状态：桶缓存、分片内存活桶、存活分片、Meta总库存、全局存活桶。
        // version 解决并发回写乱序；metaDelta表示本次真实库存事件对入口总库存的增量。
        Long result = stringRedisTemplate.execute(
                BUCKET_CACHE_UPDATE_SCRIPT,
                Arrays.asList(
                        RedisKeys.bucket(voucherId, shardNo, bucketNo),
                        RedisKeys.aliveBuckets(voucherId, shardNo),
                        RedisKeys.aliveShards(voucherId),
                        RedisKeys.meta(voucherId),
                        RedisKeys.survivorBuckets(voucherId)
                ),
                Integer.toString(stock),
                Long.toString(version),
                Integer.toString(bucketNo),
                Integer.toString(shardNo),
                Integer.toString(metaDelta)
        );
        boolean updated = result != null && result > 0;
        if (!updated) {
            log.debug("阶段三 bucket Redis 缓存跳过旧版本，voucherId={}, shardNo={}, bucketNo={}, stock={}, version={}",
                    voucherId, shardNo, bucketNo, stock, version);
        }
        return updated;
    }
}

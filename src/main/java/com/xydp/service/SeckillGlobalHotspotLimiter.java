package com.xydp.service;

import com.xydp.config.SeckillShardingProperties;
import lombok.extern.slf4j.Slf4j;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;

import javax.annotation.Resource;
import java.util.Collections;

/**
 * 阶段三全局热点并发限流。
 *
 * 与阶段二本机 Semaphore 不同，这里使用 Redis key 统一控制多个应用实例进入 DB 扣减链路的并发。
 */
@Slf4j
@Service
public class SeckillGlobalHotspotLimiter {

    private static final DefaultRedisScript<Long> ACQUIRE_SCRIPT;
    private static final DefaultRedisScript<Long> RELEASE_SCRIPT;

    static {
        ACQUIRE_SCRIPT = new DefaultRedisScript<>();
        ACQUIRE_SCRIPT.setLocation(new ClassPathResource("seckillGlobalLimitAcquire.lua"));
        ACQUIRE_SCRIPT.setResultType(Long.class);

        RELEASE_SCRIPT = new DefaultRedisScript<>();
        RELEASE_SCRIPT.setLocation(new ClassPathResource("seckillGlobalLimitRelease.lua"));
        RELEASE_SCRIPT.setResultType(Long.class);
    }

    @Resource
    private SeckillShardingProperties properties;

    @Resource
    private StringRedisTemplate stringRedisTemplate;

    public Permit tryAcquire(Long voucherId) {
        if (!properties.isEnabled()) {
            return Permit.noop();
        }
        // 这里限制的是“并发进入DB的人数”而非固定窗口QPS，可直接保护连接池和热点库存行。
        String key = RedisKeys.globalLimit(voucherId);
        try {
            Long result = stringRedisTemplate.execute(
                    ACQUIRE_SCRIPT,
                    Collections.singletonList(key),
                    Integer.toString(Math.max(1, properties.getGlobalPermits())),
                    Long.toString(Math.max(1000L, properties.getGlobalLimitTtlMillis()))
            );
            return result != null && result > 0 ? Permit.acquired(this, key) : Permit.rejected();
        } catch (Exception e) {
            // 限流基础设施异常时选择fail-closed，宁可少量拒绝，也不让无保护流量冲击库存库。
            log.warn("阶段三全局热点限流失败，直接拒绝热点请求，voucherId={}, cause={}",
                    voucherId, e.getMessage());
            return Permit.rejected();
        }
    }

    private void release(String key) {
        try {
            stringRedisTemplate.execute(RELEASE_SCRIPT, Collections.singletonList(key));
        } catch (Exception e) {
            log.warn("阶段三全局热点限流释放失败，key={}, cause={}", key, e.getMessage());
        }
    }

    public static class Permit implements AutoCloseable {
        private static final Permit REJECTED = new Permit(null, null, false);
        private static final Permit NOOP = new Permit(null, null, true);

        private final SeckillGlobalHotspotLimiter limiter;
        private final String key;
        private final boolean acquired;

        private Permit(SeckillGlobalHotspotLimiter limiter, String key, boolean acquired) {
            this.limiter = limiter;
            this.key = key;
            this.acquired = acquired;
        }

        private static Permit acquired(SeckillGlobalHotspotLimiter limiter, String key) {
            return new Permit(limiter, key, true);
        }

        private static Permit rejected() {
            return REJECTED;
        }

        private static Permit noop() {
            return NOOP;
        }

        public boolean isAcquired() {
            return acquired;
        }

        @Override
        public void close() {
            if (limiter != null && key != null) {
                limiter.release(key);
            }
        }
    }
}

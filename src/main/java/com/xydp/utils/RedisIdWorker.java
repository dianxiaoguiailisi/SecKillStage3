package com.xydp.utils;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;
import lombok.extern.slf4j.Slf4j;

import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 基于Redis的订单id生成工具类
 */
@Slf4j
@Component
public class RedisIdWorker {

    /**
     * 开始时间戳
     */
    private static final long START_TIMESTAMP = 1640995200L;

    /**
     * 序列号位数
     */
    private static final int COUNT_BITS = 32;

    private static final long LOCAL_SEQUENCE_BEGIN = 1L << 31;
    private static final AtomicLong LOCAL_COUNTER = new AtomicLong(LOCAL_SEQUENCE_BEGIN);

    @Autowired
    private StringRedisTemplate stringRedisTemplate;

    public long nextId(String keyPrefix) {
        // 1.生成时间戳
        LocalDateTime now = LocalDateTime.now();
        long nowSecond = now.toEpochSecond(ZoneOffset.UTC);
        long timestamp = nowSecond - START_TIMESTAMP;
        // 2.生成序列号
        // 2.1 获取当前日期，精确到天
        String date = now.format(DateTimeFormatter.ofPattern("yyyy:MM:dd"));
        // 2.2 自增长
        Long redisCount;
        try {
            redisCount = stringRedisTemplate.opsForValue().increment("icr:" + keyPrefix + ":" + date);
        } catch (Exception e) {
            long localCount = LOCAL_COUNTER.getAndIncrement() & 0xFFFFFFFFL;
            log.warn("Redis ID 自增失败，使用本地降级序列，keyPrefix={}, cause={}", keyPrefix, e.getMessage());
            return timestamp << COUNT_BITS | localCount;
        }
        long count = redisCount == null ? LOCAL_COUNTER.getAndIncrement() & 0xFFFFFFFFL : redisCount;
        // 3.拼接并返回
        return timestamp << COUNT_BITS | count;
    }
}

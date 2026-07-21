package com.xydp.service;

import com.xydp.config.SeckillShardingProperties;
import lombok.Data;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import javax.annotation.PostConstruct;
import javax.annotation.PreDestroy;
import javax.annotation.Resource;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * 阶段三中心桶存活分桶列表同步。
 *
 * C 端扣减链路不写中心桶；这里只在预热、运营库存调整等低频路径同步快照。
 */
@Slf4j
@Service
public class SeckillStage3SurvivorBucketService {

    @Resource
    private SeckillShardingProperties properties;

    @Resource
    private SeckillShardDataSourceManager shardManager;

    // 同一张券在一轮同步中只保留一个信号，避免每次扣减都扫描所有库。
    private final Set<Long> pendingVouchers = ConcurrentHashMap.newKeySet();
    private ScheduledExecutorService scheduler;

    @PostConstruct
    public void init() {
        if (!properties.isEnabled()) {
            return;
        }
        scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread thread = new Thread(r, "seckill-stage3-survivor-sync");
            thread.setDaemon(true);
            return thread;
        });
        long interval = Math.max(100L, properties.getCenterSyncIntervalMillis());
        scheduler.scheduleWithFixedDelay(this::drainSafely, interval, interval, TimeUnit.MILLISECONDS);
    }

    @PreDestroy
    public void shutdown() {
        drainSafely();
        if (scheduler != null) {
            scheduler.shutdownNow();
        }
    }

    /**
     * C端扣减只提交一个去重后的异步同步信号，避免同步扫描分片并更新中心桶。
     */
    public void submit(Long voucherId) {
        if (voucherId != null && properties.isEnabled()) {
            pendingVouchers.add(voucherId);
        }
    }

    public void sync(Long voucherId) {
        if (!properties.isEnabled() || shardManager.shardCount() == 0) {
            return;
        }
        try {
            syncOnce(voucherId);
        } catch (Exception e) {
            log.warn("阶段三中心桶存活分桶列表同步失败，voucherId={}, cause={}", voucherId, e.getMessage());
        }
    }

    private void syncOnce(Long voucherId) {
        // survivor_bucket 是中心表中的可观测快照，实时路由使用 Redis survivor_buckets。
        List<SurvivorBucket> buckets = querySurvivorBuckets(voucherId);
        shardManager.shard(0).getJdbcTemplate().update(
                "UPDATE tb_seckill_voucher " +
                        "SET survivor_bucket = ?, update_time = CURRENT_TIMESTAMP WHERE voucher_id = ?",
                toJson(buckets),
                voucherId
        );
    }

    private void drainSafely() {
        try {
            List<Long> vouchers = new ArrayList<>(pendingVouchers);
            for (Long voucherId : vouchers) {
                if (pendingVouchers.remove(voucherId)) {
                    try {
                        syncOnce(voucherId);
                    } catch (Exception e) {
                        // 同步失败重新入队，保证中心桶快照最终能够收敛。
                        pendingVouchers.add(voucherId);
                        log.warn("阶段三中心桶存活分桶异步同步失败，voucherId={}, cause={}",
                                voucherId, e.getMessage());
                    }
                }
            }
        } catch (Exception e) {
            log.warn("阶段三中心桶存活分桶异步同步异常，cause={}", e.getMessage());
        }
    }

    private List<SurvivorBucket> querySurvivorBuckets(Long voucherId) {
        List<SurvivorBucket> buckets = new ArrayList<>();
        // 存活桶是全局概念，必须扫描全部库存分片，不能用某一个 shard 为空推导全局售罄。
        for (SeckillShardDataSourceManager.ShardAccess shard : shardManager.allShards()) {
            buckets.addAll(shard.getJdbcTemplate().query(
                    "SELECT shard_no, bucket_no FROM tb_seckill_voucher_bucket " +
                            "WHERE voucher_id = ? AND status = 1 AND stock > 0 ORDER BY bucket_no",
                    (rs, rowNum) -> {
                        SurvivorBucket bucket = new SurvivorBucket();
                        bucket.setShardNo(rs.getInt("shard_no"));
                        bucket.setBucketNo(rs.getInt("bucket_no"));
                        return bucket;
                    },
                    voucherId
            ));
        }
        return buckets;
    }

    private String toJson(List<SurvivorBucket> buckets) {
        StringBuilder builder = new StringBuilder("[");
        for (int i = 0; i < buckets.size(); i++) {
            SurvivorBucket bucket = buckets.get(i);
            if (i > 0) {
                builder.append(',');
            }
            builder.append("{\"shardNo\":")
                    .append(bucket.getShardNo())
                    .append(",\"bucketNo\":")
                    .append(bucket.getBucketNo())
                    .append('}');
        }
        builder.append(']');
        return builder.toString();
    }

    @Data
    private static class SurvivorBucket {
        private int shardNo;
        private int bucketNo;
    }
}

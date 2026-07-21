package com.xydp.service;

import com.xydp.config.SeckillShardingProperties;
import com.xydp.dto.SeckillStockAdjustmentResult;
import com.xydp.utils.RedisIdWorker;
import lombok.Data;
import lombok.extern.slf4j.Slf4j;
import org.springframework.dao.EmptyResultDataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import javax.annotation.PostConstruct;
import javax.annotation.PreDestroy;
import javax.annotation.Resource;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * 阶段三中心桶库存调整。
 *
 * 追加库存：中心桶先增加 occupy_quantity，再通过后台明细异步分配到分桶。
 * 运营减库存：只扣指定分桶，中心桶由异步汇总扣减，避免跨库大事务。
 */
@Slf4j
@Service
public class SeckillStage3StockAdjustmentService {

    private static final int ADJUST_TYPE_INCREASE = 1;
    private static final int ADJUST_TYPE_DECREASE = 2;

    private static final int STATUS_PENDING = 0;
    private static final int STATUS_PROCESSING = 1;
    private static final int STATUS_SUCCESS = 2;
    private static final int STATUS_FAILED = 3;

    private static final int FLOW_TYPE_INCREASE = 3;
    private static final int FLOW_TYPE_ADMIN_DECREASE = 4;

    @Resource
    private SeckillShardingProperties properties;

    @Resource
    private SeckillShardDataSourceManager shardManager;

    @Resource
    private RedisIdWorker redisIdWorker;

    @Resource
    private SeckillStage3BucketCacheService bucketCacheService;

    @Resource
    private SeckillStage3CenterSyncService centerSyncService;

    @Resource
    private SeckillStage3SurvivorBucketService survivorBucketService;

    private ScheduledExecutorService scheduler;

    @PostConstruct
    public void init() {
        if (!enabled()) {
            return;
        }
        long interval = Math.max(50L, properties.getStockAdjustmentIntervalMillis());
        scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread thread = new Thread(r, "seckill-stage3-stock-adjustment");
            thread.setDaemon(true);
            return thread;
        });
        scheduler.scheduleWithFixedDelay(this::drainSafely, interval, interval, TimeUnit.MILLISECONDS);
    }

    @PreDestroy
    public void shutdown() {
        if (scheduler != null) {
            scheduler.shutdownNow();
        }
    }

    public boolean enabled() {
        return properties.isEnabled() && properties.isStockAdjustmentEnabled();
    }

    public SeckillStockAdjustmentResult increaseStock(Long voucherId, int amount) {
        validateVoucherAndAmount(voucherId, amount);
        ensureEnabled();

        long adjustmentId = redisIdWorker.nextId("stock_adjustment");
        List<AllocationPlan> plans = buildAllocationPlan(amount);
        SeckillShardDataSourceManager.ShardAccess centerShard = shardManager.shard(0);

        // 第一段事务只写中心库：先把数量记为占用，并生成可重试的分桶明细。
        // 此时还不能将这批库存当作已可售，真正可售要等物理桶落库成功。
        centerShard.getTransactionTemplate().execute(status -> {
            int rows = centerShard.getJdbcTemplate().update(
                    "UPDATE tb_seckill_voucher " +
                            "SET occupy_quantity = occupy_quantity + ?, " +
                            "setting_quantity = setting_quantity + ?, " +
                            "stock = stock + ?, " +
                            "version = version + 1, " +
                            "update_time = CURRENT_TIMESTAMP " +
                            "WHERE voucher_id = ?",
                    amount,
                    amount,
                    amount,
                    voucherId
            );
            if (rows != 1) {
                throw new IllegalArgumentException("秒杀中心桶不存在：" + voucherId);
            }

            centerShard.getJdbcTemplate().update(
                    "INSERT INTO tb_seckill_stock_adjustment " +
                            "(id, voucher_id, adjustment_type, quantity, processed_quantity, status) " +
                            "VALUES (?, ?, ?, ?, 0, ?)",
                    adjustmentId,
                    voucherId,
                    ADJUST_TYPE_INCREASE,
                    amount,
                    STATUS_PENDING
            );

            for (AllocationPlan plan : plans) {
                centerShard.getJdbcTemplate().update(
                        "INSERT INTO tb_seckill_stock_adjustment_detail " +
                                "(id, adjustment_id, voucher_id, adjustment_type, shard_no, bucket_no, quantity, status) " +
                                "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                        redisIdWorker.nextId("stock_adjustment_detail"),
                        adjustmentId,
                        voucherId,
                        ADJUST_TYPE_INCREASE,
                        plan.getShardNo(),
                        plan.getBucketNo(),
                        plan.getQuantity(),
                        STATUS_PENDING
                );
            }
            return null;
        });

        triggerDrain();

        SeckillStockAdjustmentResult result = queryCenterStock(voucherId);
        result.setAccepted(true);
        result.setAdjustmentId(adjustmentId);
        result.setAmount(amount);
        result.setMessage("追加库存已进入中心桶预占，后台异步分配到分桶");
        return result;
    }

    public SeckillStockAdjustmentResult decreaseBucketStock(Long voucherId, int shardNo, int bucketNo, int amount) {
        validateVoucherAndAmount(voucherId, amount);
        ensureEnabled();
        validateShardAndBucket(shardNo, bucketNo);

        long adjustmentId = redisIdWorker.nextId("stock_adjustment");
        long detailId = redisIdWorker.nextId("stock_adjustment_detail");
        SeckillShardDataSourceManager.ShardAccess shard = shardManager.shard(shardNo);

        // 运营减库存是低频定向操作：只修改指定物理桶，不参与 C 端的全局随机选桶。
        DecreaseResult decreaseResult = shard.getTransactionTemplate().execute(status ->
                applyBucketDecrease(shard, voucherId, bucketNo, amount, adjustmentId));

        if (decreaseResult == null || !decreaseResult.isSuccess()) {
            SeckillStockAdjustmentResult result = new SeckillStockAdjustmentResult();
            result.setAccepted(false);
            result.setVoucherId(voucherId);
            result.setAmount(amount);
            result.setShardNo(shardNo);
            result.setBucketNo(bucketNo);
            result.setMaxReducible(decreaseResult == null ? 0 : decreaseResult.getCurrentStock());
            result.setBucketStock(decreaseResult == null ? 0 : decreaseResult.getCurrentStock());
            result.setMessage("指定分桶库存不足，最大可减少库存为 " + result.getMaxReducible());
            return result;
        }

        recordDecreaseAdjustment(adjustmentId, detailId, voucherId, shardNo, bucketNo, amount);
        centerSyncService.recordDeduct(voucherId, amount);
        bucketCacheService.updateBucket(voucherId, shardNo, bucketNo,
                decreaseResult.getCurrentStock(), decreaseResult.getVersion(), -amount);
        survivorBucketService.sync(voucherId);

        SeckillStockAdjustmentResult result = queryCenterStock(voucherId);
        result.setAccepted(true);
        result.setAdjustmentId(adjustmentId);
        result.setAmount(amount);
        result.setShardNo(shardNo);
        result.setBucketNo(bucketNo);
        result.setBucketStock(decreaseResult.getCurrentStock());
        result.setBucketVersion(decreaseResult.getVersion());
        result.setMessage("指定分桶库存已减少，中心桶库存将异步汇总");
        return result;
    }

    public SeckillStockAdjustmentResult queryCenterStock(Long voucherId) {
        if (voucherId == null) {
            throw new IllegalArgumentException("voucherId 不能为空");
        }
        ensureEnabled();
        return shardManager.shard(0).getJdbcTemplate().queryForObject(
                "SELECT voucher_id, saleable_quantity, occupy_quantity, setting_quantity, stock " +
                        "FROM tb_seckill_voucher WHERE voucher_id = ?",
                (rs, rowNum) -> {
                    SeckillStockAdjustmentResult result = new SeckillStockAdjustmentResult();
                    result.setAccepted(true);
                    result.setVoucherId(rs.getLong("voucher_id"));
                    result.setSaleableQuantity(rs.getInt("saleable_quantity"));
                    result.setOccupyQuantity(rs.getInt("occupy_quantity"));
                    result.setSettingQuantity(rs.getInt("setting_quantity"));
                    result.setDisplayQuantity(rs.getInt("saleable_quantity") + rs.getInt("occupy_quantity"));
                    result.setMessage("中心桶库存查询成功");
                    return result;
                },
                voucherId
        );
    }

    private void drainSafely() {
        try {
            drain();
        } catch (Exception e) {
            log.warn("阶段三库存调整后台任务异常，cause={}", e.getMessage());
        }
    }

    private void drain() {
        if (!enabled() || shardManager.shardCount() == 0) {
            return;
        }
        // 扫描待处理和超时 PROCESSING 明细，实现应用重启后的继续分配。
        List<AdjustmentDetailRow> rows = queryPendingDetails();
        Set<Long> vouchersToSync = new HashSet<>();
        for (AdjustmentDetailRow row : rows) {
            try {
                if (!claimDetail(row)) {
                    continue;
                }
                if (row.getAdjustmentType() != ADJUST_TYPE_INCREASE) {
                    markDetailFailed(row, "不支持的库存调整类型：" + row.getAdjustmentType());
                    continue;
                }
                ApplyIncreaseResult applyResult = applyIncreaseToBucket(row);
                boolean completed = completeIncreaseDetail(row);
                if (completed) {
                    bucketCacheService.updateBucket(row.getVoucherId(), row.getShardNo(), row.getBucketNo(),
                            applyResult.getBucketStock(), applyResult.getBucketVersion(), row.getQuantity());
                    vouchersToSync.add(row.getVoucherId());
                }
            } catch (Exception e) {
                markDetailFailed(row, e.getMessage());
            }
        }
        for (Long voucherId : vouchersToSync) {
            survivorBucketService.sync(voucherId);
        }
    }

    private List<AdjustmentDetailRow> queryPendingDetails() {
        JdbcTemplate jdbcTemplate = shardManager.shard(0).getJdbcTemplate();
        int batchSize = Math.max(1, properties.getStockAdjustmentBatchSize());
        int maxRetryTimes = Math.max(1, properties.getStockAdjustmentMaxRetryTimes());
        int timeoutSeconds = Math.max(1, properties.getStockAdjustmentProcessingTimeoutSeconds());

        return jdbcTemplate.query(
                "SELECT d.id, d.adjustment_id, d.voucher_id, d.adjustment_type, " +
                        "d.shard_no, d.bucket_no, d.quantity, d.retry_count " +
                        "FROM tb_seckill_stock_adjustment_detail d " +
                        "JOIN tb_seckill_stock_adjustment a ON a.id = d.adjustment_id " +
                        "WHERE a.status <> ? AND d.retry_count < ? AND " +
                        "(d.status IN (?, ?) OR " +
                        "(d.status = ? AND TIMESTAMPDIFF(SECOND, d.update_time, CURRENT_TIMESTAMP) >= ?)) " +
                        "ORDER BY d.update_time, d.id LIMIT ?",
                new Object[]{
                        STATUS_SUCCESS,
                        maxRetryTimes,
                        STATUS_PENDING,
                        STATUS_FAILED,
                        STATUS_PROCESSING,
                        timeoutSeconds,
                        batchSize
                },
                (rs, rowNum) -> {
                    AdjustmentDetailRow row = new AdjustmentDetailRow();
                    row.setId(rs.getLong("id"));
                    row.setAdjustmentId(rs.getLong("adjustment_id"));
                    row.setVoucherId(rs.getLong("voucher_id"));
                    row.setAdjustmentType(rs.getInt("adjustment_type"));
                    row.setShardNo(rs.getInt("shard_no"));
                    row.setBucketNo(rs.getInt("bucket_no"));
                    row.setQuantity(rs.getInt("quantity"));
                    row.setRetryCount(rs.getInt("retry_count"));
                    return row;
                }
        );
    }

    private boolean claimDetail(AdjustmentDetailRow row) {
        int maxRetryTimes = Math.max(1, properties.getStockAdjustmentMaxRetryTimes());
        int timeoutSeconds = Math.max(1, properties.getStockAdjustmentProcessingTimeoutSeconds());
        // 条件更新相当于抢占明细，多实例同时扫描时只有一个实例能处理。
        int rows = shardManager.shard(0).getJdbcTemplate().update(
                "UPDATE tb_seckill_stock_adjustment_detail " +
                        "SET status = ?, retry_count = retry_count + 1, last_error = NULL, update_time = CURRENT_TIMESTAMP " +
                        "WHERE id = ? AND retry_count < ? AND " +
                        "(status IN (?, ?) OR " +
                        "(status = ? AND TIMESTAMPDIFF(SECOND, update_time, CURRENT_TIMESTAMP) >= ?))",
                STATUS_PROCESSING,
                row.getId(),
                maxRetryTimes,
                STATUS_PENDING,
                STATUS_FAILED,
                STATUS_PROCESSING,
                timeoutSeconds
        );
        return rows == 1;
    }

    private ApplyIncreaseResult applyIncreaseToBucket(AdjustmentDetailRow row) {
        SeckillShardDataSourceManager.ShardAccess shard = shardManager.shard(row.getShardNo());
        return shard.getTransactionTemplate().execute(status -> {
            JdbcTemplate jdbcTemplate = shard.getJdbcTemplate();
            // apply 表以 adjustment_detail_id 做幂等门闩：如果物理库已成功、
            // 但中心库回写前崩溃，重试也不会重复加库存。
            int applyRows = jdbcTemplate.update(
                    "INSERT IGNORE INTO tb_seckill_stock_adjustment_apply " +
                            "(id, adjustment_id, adjustment_detail_id, voucher_id, adjustment_type, bucket_no, quantity) " +
                            "VALUES (?, ?, ?, ?, ?, ?, ?)",
                    redisIdWorker.nextId("stock_adjustment_apply"),
                    row.getAdjustmentId(),
                    row.getId(),
                    row.getVoucherId(),
                    row.getAdjustmentType(),
                    row.getBucketNo(),
                    row.getQuantity()
            );

            if (applyRows > 0) {
                jdbcTemplate.update(
                        "INSERT INTO tb_seckill_voucher_bucket " +
                                "(voucher_id, shard_no, bucket_no, stock, version, status) " +
                                "VALUES (?, ?, ?, ?, 1, 1) " +
                                "ON DUPLICATE KEY UPDATE stock = stock + VALUES(stock), " +
                                "version = version + 1, status = 1, update_time = CURRENT_TIMESTAMP",
                        row.getVoucherId(),
                        row.getShardNo(),
                        row.getBucketNo(),
                        row.getQuantity()
                );
                jdbcTemplate.update(
                        "INSERT INTO tb_seckill_stock_flow " +
                                "(id, order_id, voucher_id, user_id, shard_no, bucket_no, change_quantity, flow_type, event_status) " +
                                "VALUES (?, ?, ?, 0, ?, ?, ?, ?, ?)",
                        redisIdWorker.nextId("stock_flow"),
                        row.getId(),
                        row.getVoucherId(),
                        row.getShardNo(),
                        row.getBucketNo(),
                        row.getQuantity(),
                        FLOW_TYPE_INCREASE,
                        SeckillStage3OrderOutboxService.OUTBOX_STATUS_SUCCESS
                );
            }

            BucketRow bucket = queryBucket(jdbcTemplate, row.getVoucherId(), row.getShardNo(), row.getBucketNo());
            ApplyIncreaseResult result = new ApplyIncreaseResult();
            result.setBucketStock(bucket.getStock());
            result.setBucketVersion(bucket.getVersion());
            return result;
        });
    }

    private boolean completeIncreaseDetail(AdjustmentDetailRow row) {
        // 第二段中心库事务：明细置成功、汇总已处理数，并把占用库存转为可售库存。
        Boolean completed = shardManager.shard(0).getTransactionTemplate().execute(status -> {
            JdbcTemplate jdbcTemplate = shardManager.shard(0).getJdbcTemplate();
            int detailRows = jdbcTemplate.update(
                    "UPDATE tb_seckill_stock_adjustment_detail " +
                            "SET status = ?, last_error = NULL, update_time = CURRENT_TIMESTAMP " +
                            "WHERE id = ? AND status <> ?",
                    STATUS_SUCCESS,
                    row.getId(),
                    STATUS_SUCCESS
            );
            if (detailRows != 1) {
                return false;
            }

            jdbcTemplate.update(
                    "UPDATE tb_seckill_stock_adjustment " +
                            "SET status = IF(processed_quantity + ? >= quantity, ?, ?), " +
                            "processed_quantity = LEAST(quantity, processed_quantity + ?), " +
                            "last_error = NULL, update_time = CURRENT_TIMESTAMP " +
                            "WHERE id = ?",
                    row.getQuantity(),
                    STATUS_SUCCESS,
                    STATUS_PENDING,
                    row.getQuantity(),
                    row.getAdjustmentId()
            );

            jdbcTemplate.update(
                    "UPDATE tb_seckill_voucher " +
                            "SET saleable_quantity = saleable_quantity + ?, " +
                            "occupy_quantity = GREATEST(occupy_quantity - ?, 0), " +
                            "version = version + 1, " +
                            "update_time = CURRENT_TIMESTAMP " +
                            "WHERE voucher_id = ?",
                    row.getQuantity(),
                    row.getQuantity(),
                    row.getVoucherId()
            );
            return true;
        });
        return Boolean.TRUE.equals(completed);
    }

    private DecreaseResult applyBucketDecrease(SeckillShardDataSourceManager.ShardAccess shard,
                                               Long voucherId,
                                               int bucketNo,
                                               int amount,
                                               long adjustmentId) {
        // 「stock >= amount」条件更新是减库存不会减成负数的最终保障。
        JdbcTemplate jdbcTemplate = shard.getJdbcTemplate();
        int rows = jdbcTemplate.update(
                "UPDATE tb_seckill_voucher_bucket " +
                        "SET status = IF(stock - ? > 0, 1, 0), " +
                        "stock = stock - ?, version = version + 1, update_time = CURRENT_TIMESTAMP " +
                        "WHERE voucher_id = ? AND shard_no = ? AND bucket_no = ? AND stock >= ?",
                amount,
                amount,
                voucherId,
                shard.getShardNo(),
                bucketNo,
                amount
        );
        if (rows != 1) {
            DecreaseResult result = new DecreaseResult();
            result.setSuccess(false);
            result.setCurrentStock(queryBucketStockQuietly(jdbcTemplate, voucherId, shard.getShardNo(), bucketNo));
            return result;
        }

        BucketRow bucket = queryBucket(jdbcTemplate, voucherId, shard.getShardNo(), bucketNo);
        jdbcTemplate.update(
                "INSERT INTO tb_seckill_stock_flow " +
                        "(id, order_id, voucher_id, user_id, shard_no, bucket_no, change_quantity, flow_type, event_status) " +
                        "VALUES (?, ?, ?, 0, ?, ?, ?, ?, ?)",
                redisIdWorker.nextId("stock_flow"),
                adjustmentId,
                voucherId,
                shard.getShardNo(),
                bucketNo,
                -amount,
                FLOW_TYPE_ADMIN_DECREASE,
                SeckillStage3OrderOutboxService.OUTBOX_STATUS_SUCCESS
        );

        DecreaseResult result = new DecreaseResult();
        result.setSuccess(true);
        result.setCurrentStock(bucket.getStock());
        result.setVersion(bucket.getVersion());
        return result;
    }

    private void recordDecreaseAdjustment(long adjustmentId, long detailId, Long voucherId,
                                          int shardNo, int bucketNo, int amount) {
        try {
            shardManager.shard(0).getTransactionTemplate().execute(status -> {
                JdbcTemplate jdbcTemplate = shardManager.shard(0).getJdbcTemplate();
                jdbcTemplate.update(
                        "INSERT INTO tb_seckill_stock_adjustment " +
                                "(id, voucher_id, adjustment_type, quantity, processed_quantity, status) " +
                                "VALUES (?, ?, ?, ?, ?, ?)",
                        adjustmentId,
                        voucherId,
                        ADJUST_TYPE_DECREASE,
                        amount,
                        amount,
                        STATUS_SUCCESS
                );
                jdbcTemplate.update(
                        "INSERT INTO tb_seckill_stock_adjustment_detail " +
                                "(id, adjustment_id, voucher_id, adjustment_type, shard_no, bucket_no, quantity, status) " +
                                "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                        detailId,
                        adjustmentId,
                        voucherId,
                        ADJUST_TYPE_DECREASE,
                        shardNo,
                        bucketNo,
                        amount,
                        STATUS_SUCCESS
                );
                return null;
            });
        } catch (Exception e) {
            log.warn("阶段三运营减库存调整记录写入失败，adjustmentId={}, voucherId={}, cause={}",
                    adjustmentId, voucherId, e.getMessage());
        }
    }

    private void markDetailFailed(AdjustmentDetailRow row, String error) {
        String message = truncate(error);
        try {
            JdbcTemplate jdbcTemplate = shardManager.shard(0).getJdbcTemplate();
            jdbcTemplate.update(
                    "UPDATE tb_seckill_stock_adjustment_detail " +
                            "SET status = ?, last_error = ?, update_time = CURRENT_TIMESTAMP WHERE id = ?",
                    STATUS_FAILED,
                    message,
                    row.getId()
            );
            jdbcTemplate.update(
                    "UPDATE tb_seckill_stock_adjustment " +
                            "SET status = ?, retry_count = retry_count + 1, last_error = ?, update_time = CURRENT_TIMESTAMP " +
                            "WHERE id = ? AND status <> ?",
                    STATUS_FAILED,
                    message,
                    row.getAdjustmentId(),
                    STATUS_SUCCESS
            );
        } catch (Exception e) {
            log.warn("阶段三库存调整失败状态写入异常，detailId={}, cause={}", row.getId(), e.getMessage());
        }
    }

    private List<AllocationPlan> buildAllocationPlan(int amount) {
        int shardCount = Math.max(1, shardManager.shardCount());
        int bucketCount = Math.max(1, properties.getBucketCountPerShard());
        int parts = shardCount * bucketCount;
        int base = amount / parts;
        int remainder = amount % parts;
        List<AllocationPlan> plans = new ArrayList<>();
        for (int i = 0; i < parts; i++) {
            int quantity = base + (i < remainder ? 1 : 0);
            if (quantity <= 0) {
                continue;
            }
            AllocationPlan plan = new AllocationPlan();
            plan.setShardNo(i % shardCount);
            plan.setBucketNo(i / shardCount);
            plan.setQuantity(quantity);
            plans.add(plan);
        }
        return plans;
    }

    private BucketRow queryBucket(JdbcTemplate jdbcTemplate, Long voucherId, int shardNo, int bucketNo) {
        return jdbcTemplate.queryForObject(
                "SELECT stock, version FROM tb_seckill_voucher_bucket " +
                        "WHERE voucher_id = ? AND shard_no = ? AND bucket_no = ?",
                (rs, rowNum) -> {
                    BucketRow row = new BucketRow();
                    row.setStock(rs.getInt("stock"));
                    row.setVersion(rs.getLong("version"));
                    return row;
                },
                voucherId,
                shardNo,
                bucketNo
        );
    }

    private int queryBucketStockQuietly(JdbcTemplate jdbcTemplate, Long voucherId, int shardNo, int bucketNo) {
        try {
            Integer stock = jdbcTemplate.queryForObject(
                    "SELECT stock FROM tb_seckill_voucher_bucket " +
                            "WHERE voucher_id = ? AND shard_no = ? AND bucket_no = ?",
                    Integer.class,
                    voucherId,
                    shardNo,
                    bucketNo
            );
            return stock == null ? 0 : stock;
        } catch (EmptyResultDataAccessException e) {
            return 0;
        }
    }

    private void triggerDrain() {
        if (scheduler != null) {
            scheduler.submit(this::drainSafely);
        }
    }

    private void ensureEnabled() {
        if (!enabled()) {
            throw new IllegalStateException("阶段三库存调整未启用，请检查 seckill.sharding 配置");
        }
    }

    private void validateVoucherAndAmount(Long voucherId, int amount) {
        if (voucherId == null) {
            throw new IllegalArgumentException("voucherId 不能为空");
        }
        if (amount <= 0) {
            throw new IllegalArgumentException("库存调整数量必须大于 0");
        }
    }

    private void validateShardAndBucket(int shardNo, int bucketNo) {
        if (shardNo < 0 || shardNo >= shardManager.shardCount()) {
            throw new IllegalArgumentException("非法 shardNo：" + shardNo);
        }
        int bucketCount = Math.max(1, properties.getBucketCountPerShard());
        if (bucketNo < 0 || bucketNo >= bucketCount) {
            throw new IllegalArgumentException("非法 bucketNo：" + bucketNo);
        }
    }

    private String truncate(String message) {
        if (message == null) {
            return null;
        }
        return message.length() <= 512 ? message : message.substring(0, 512);
    }

    @Data
    private static class AllocationPlan {
        private int shardNo;
        private int bucketNo;
        private int quantity;
    }

    @Data
    private static class AdjustmentDetailRow {
        private Long id;
        private Long adjustmentId;
        private Long voucherId;
        private Integer adjustmentType;
        private Integer shardNo;
        private Integer bucketNo;
        private Integer quantity;
        private Integer retryCount;
    }

    @Data
    private static class BucketRow {
        private int stock;
        private long version;
    }

    @Data
    private static class ApplyIncreaseResult {
        private int bucketStock;
        private long bucketVersion;
    }

    @Data
    private static class DecreaseResult {
        private boolean success;
        private int currentStock;
        private long version;
    }
}

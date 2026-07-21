package com.xydp.service;

import com.xydp.config.SeckillShardingProperties;
import com.xydp.utils.RedisIdWorker;
import lombok.Data;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.dao.EmptyResultDataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.TransactionStatus;

import javax.annotation.PostConstruct;
import javax.annotation.PreDestroy;
import javax.annotation.Resource;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

/**
 * 阶段三同 shard 异步库存桶调拨。
 */
@Slf4j
@Service
public class SeckillBucketTransferService {

    private static final int STATUS_SUCCESS = 1;
    private static final int STATUS_SKIPPED = 2;
    private static final int STATUS_FAILED = 3;

    @Resource
    private SeckillShardingProperties properties;

    @Resource
    private SeckillShardDataSourceManager shardManager;

    @Resource
    private RedissonClient redissonClient;

    @Resource
    private RedisIdWorker redisIdWorker;

    @Resource
    private SeckillStage3BucketCacheService bucketCacheService;

    @Resource
    private StringRedisTemplate stringRedisTemplate;

    private BlockingQueue<TransferTask> queue;
    private ExecutorService workers;

    @PostConstruct
    public void init() {
        if (!properties.isEnabled() || !properties.isTransferEnabled()) {
            return;
        }
        queue = new LinkedBlockingQueue<>(Math.max(1, properties.getTransferQueueCapacity()));
        workers = Executors.newFixedThreadPool(Math.max(1, properties.getTransferThreads()), r -> {
            Thread thread = new Thread(r, "seckill-bucket-transfer");
            thread.setDaemon(true);
            return thread;
        });
        for (int i = 0; i < Math.max(1, properties.getTransferThreads()); i++) {
            workers.submit(this::consume);
        }
    }

    @PreDestroy
    public void shutdown() {
        if (workers != null) {
            workers.shutdownNow();
        }
    }

    public void submit(Long voucherId, int shardNo, int targetBucketNo) {
        if (!properties.isEnabled() || !properties.isTransferEnabled() || queue == null) {
            return;
        }
        // 调拨是空桶出现后的后台优化，内存队列丢任务不会破坏扣减正确性；
        // 后续请求仍可以再次触发调拨。
        if (!markTransferSubmitted(voucherId, shardNo, targetBucketNo)) {
            return;
        }
        boolean offered = queue.offer(new TransferTask(voucherId, shardNo, targetBucketNo));
        if (!offered) {
            log.warn("阶段三库存桶调拨队列已满，丢弃任务，voucherId={}, shardNo={}, targetBucketNo={}",
                    voucherId, shardNo, targetBucketNo);
        }
    }

    private boolean markTransferSubmitted(Long voucherId, int shardNo, int targetBucketNo) {
        long debounceMillis = properties.getTransferDebounceMillis();
        if (debounceMillis <= 0) {
            return true;
        }
        // 去重键只用来抑制短时间内的调拨风暴，真正的互斥由 doTransfer 中的分布式锁保证。
        String debounceKey = RedisKeys.transferDebounce(voucherId, shardNo, targetBucketNo);
        Boolean marked = stringRedisTemplate.opsForValue().setIfAbsent(
                debounceKey,
                "1",
                debounceMillis,
                TimeUnit.MILLISECONDS
        );
        return Boolean.TRUE.equals(marked);
    }

    private void consume() {
        while (!Thread.currentThread().isInterrupted()) {
            try {
                doTransfer(queue.take());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } catch (Exception e) {
                log.warn("阶段三库存桶异步调拨异常，cause={}", e.getMessage());
            }
        }
    }

    private void doTransfer(TransferTask task) throws InterruptedException {
        // 锁粒度是「券 + shard + 目标桶」，不同目标桶可并行调拨。
        String lockKey = RedisKeys.transferLock(task.getVoucherId(), task.getShardNo(), task.getTargetBucketNo());
        RLock lock = redissonClient.getLock(lockKey);
        boolean locked = lock.tryLock(0, Math.max(1L, properties.getTransferLockLeaseMillis()), TimeUnit.MILLISECONDS);
        if (!locked) {
            return;
        }
        try {
            transferWithLock(task);
        } finally {
            if (lock.isHeldByCurrentThread()) {
                lock.unlock();
            }
        }
    }

    private void transferWithLock(TransferTask task) {
        SeckillShardDataSourceManager.ShardAccess shard = shardManager.shard(task.getShardNo());
        JdbcTemplate jdbcTemplate = shard.getJdbcTemplate();

        BucketRow source;
        try {
            // 优先从同一 shard 中库存最多的桶拆分，避免跨库事务。
            source = jdbcTemplate.queryForObject(
                    "SELECT bucket_no, stock, version FROM tb_seckill_voucher_bucket " +
                            "WHERE voucher_id = ? AND shard_no = ? AND bucket_no <> ? AND stock > ? " +
                            "ORDER BY stock DESC LIMIT 1",
                    (rs, rowNum) -> {
                        BucketRow row = new BucketRow();
                        row.setBucketNo(rs.getInt("bucket_no"));
                        row.setStock(rs.getInt("stock"));
                        row.setVersion(rs.getLong("version"));
                        return row;
                    },
                    task.getVoucherId(),
                    task.getShardNo(),
                    task.getTargetBucketNo(),
                    Math.max(0, properties.getTransferThreshold())
            );
        } catch (EmptyResultDataAccessException e) {
            recordTransfer(shard, task, -1, 0, STATUS_SKIPPED);
            return;
        }

        // 最多拿走源桶的一半，避免为了救活一个桶又立即掏空另一个桶。
        int quantity = Math.min(source.getStock() / 2, Math.max(1, properties.getTransferBatchSize()));
        if (quantity <= 0) {
            recordTransfer(shard, task, source.getBucketNo(), 0, STATUS_SKIPPED);
            return;
        }

        TransferResult result = shard.getTransactionTemplate().execute(status ->
                executeTransfer(shard, status, task, source.getBucketNo(), quantity));
        if (result == null || !result.success) {
            return;
        }
        refreshRedis(task, source.getBucketNo(), result);
    }

    private TransferResult executeTransfer(SeckillShardDataSourceManager.ShardAccess shard,
                                           TransactionStatus status,
                                           TransferTask task,
                                           int sourceBucketNo,
                                           int quantity) {
        // 源桶扣减、目标桶增加和调拨记录都在同一 shard 本地事务内，
        // 因此调拨前后物理总库存不变。
        JdbcTemplate jdbcTemplate = shard.getJdbcTemplate();
        int sourceRows = jdbcTemplate.update(
                "UPDATE tb_seckill_voucher_bucket " +
                        "SET stock = stock - ?, version = version + 1, update_time = CURRENT_TIMESTAMP " +
                        "WHERE voucher_id = ? AND shard_no = ? AND bucket_no = ? AND stock >= ?",
                quantity,
                task.getVoucherId(),
                task.getShardNo(),
                sourceBucketNo,
                quantity
        );
        if (sourceRows != 1) {
            status.setRollbackOnly();
            return TransferResult.failed();
        }

        int targetRows = jdbcTemplate.update(
                "UPDATE tb_seckill_voucher_bucket " +
                        "SET stock = stock + ?, version = version + 1, status = 1, update_time = CURRENT_TIMESTAMP " +
                        "WHERE voucher_id = ? AND shard_no = ? AND bucket_no = ?",
                quantity,
                task.getVoucherId(),
                task.getShardNo(),
                task.getTargetBucketNo()
        );
        if (targetRows != 1) {
            status.setRollbackOnly();
            return TransferResult.failed();
        }

        long transferId = redisIdWorker.nextId("bucket_transfer");
        jdbcTemplate.update(
                "INSERT INTO tb_seckill_bucket_transfer " +
                        "(id, voucher_id, shard_no, from_bucket_no, to_bucket_no, quantity, status) " +
                        "VALUES (?, ?, ?, ?, ?, ?, ?)",
                transferId,
                task.getVoucherId(),
                task.getShardNo(),
                sourceBucketNo,
                task.getTargetBucketNo(),
                quantity,
                STATUS_SUCCESS
        );

        BucketRow sourceAfter = queryBucket(jdbcTemplate, task.getVoucherId(), task.getShardNo(), sourceBucketNo);
        BucketRow targetAfter = queryBucket(jdbcTemplate, task.getVoucherId(), task.getShardNo(), task.getTargetBucketNo());

        TransferResult result = new TransferResult();
        result.success = true;
        result.quantity = quantity;
        result.sourceStock = sourceAfter.getStock();
        result.sourceVersion = sourceAfter.getVersion();
        result.targetStock = targetAfter.getStock();
        result.targetVersion = targetAfter.getVersion();
        return result;
    }

    private BucketRow queryBucket(JdbcTemplate jdbcTemplate, Long voucherId, int shardNo, int bucketNo) {
        return jdbcTemplate.queryForObject(
                "SELECT bucket_no, stock, version FROM tb_seckill_voucher_bucket " +
                        "WHERE voucher_id = ? AND shard_no = ? AND bucket_no = ?",
                (rs, rowNum) -> {
                    BucketRow row = new BucketRow();
                    row.setBucketNo(rs.getInt("bucket_no"));
                    row.setStock(rs.getInt("stock"));
                    row.setVersion(rs.getLong("version"));
                    return row;
                },
                voucherId,
                shardNo,
                bucketNo
        );
    }

    private void recordTransfer(SeckillShardDataSourceManager.ShardAccess shard, TransferTask task,
                                int sourceBucketNo, int quantity, int status) {
        try {
            shard.getJdbcTemplate().update(
                    "INSERT INTO tb_seckill_bucket_transfer " +
                            "(id, voucher_id, shard_no, from_bucket_no, to_bucket_no, quantity, status) " +
                            "VALUES (?, ?, ?, ?, ?, ?, ?)",
                    redisIdWorker.nextId("bucket_transfer"),
                    task.getVoucherId(),
                    task.getShardNo(),
                    sourceBucketNo,
                    task.getTargetBucketNo(),
                    quantity,
                    status
            );
        } catch (Exception e) {
            log.warn("阶段三库存桶调拨记录写入失败，voucherId={}, shardNo={}, targetBucketNo={}, cause={}",
                    task.getVoucherId(), task.getShardNo(), task.getTargetBucketNo(), e.getMessage());
        }
    }

    private void refreshRedis(TransferTask task, int sourceBucketNo, TransferResult result) {
        Long voucherId = task.getVoucherId();
        int shardNo = task.getShardNo();
        try {
            // 只有 DB 事务提交后才刷新 Redis；updateBucket 会同时维护全局存活桶集合。
            bucketCacheService.updateBucket(voucherId, shardNo, sourceBucketNo,
                    result.sourceStock, result.sourceVersion, 0);
            bucketCacheService.updateBucket(voucherId, shardNo, task.getTargetBucketNo(),
                    result.targetStock, result.targetVersion, 0);
        } catch (Exception e) {
            log.warn("阶段三库存桶调拨 Redis 刷新失败，voucherId={}, shardNo={}, targetBucketNo={}, cause={}",
                    voucherId, shardNo, task.getTargetBucketNo(), e.getMessage());
        }
    }

    private static class TransferTask {
        private final Long voucherId;
        private final int shardNo;
        private final int targetBucketNo;

        private TransferTask(Long voucherId, int shardNo, int targetBucketNo) {
            this.voucherId = voucherId;
            this.shardNo = shardNo;
            this.targetBucketNo = targetBucketNo;
        }

        private Long getVoucherId() {
            return voucherId;
        }

        private int getShardNo() {
            return shardNo;
        }

        private int getTargetBucketNo() {
            return targetBucketNo;
        }
    }

    @Data
    private static class BucketRow {
        private int bucketNo;
        private int stock;
        private long version;
    }

    private static class TransferResult {
        private boolean success;
        private int quantity;
        private int sourceStock;
        private long sourceVersion;
        private int targetStock;
        private long targetVersion;

        private static TransferResult failed() {
            return new TransferResult();
        }
    }
}

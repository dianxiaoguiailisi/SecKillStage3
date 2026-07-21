package com.xydp.service;

import com.xydp.utils.RedisIdWorker;
import lombok.Data;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.EmptyResultDataAccessException;
import org.springframework.stereotype.Service;

import javax.annotation.Resource;

/**
 * 独立快照库访问服务。
 *
 * 快照固定一次购买请求的库存分片，并通过 route_version 控制同分片安全换桶；是否真实扣减成功，
 * 必须以库存分片中的 tb_seckill_stock_flow 为准。
 */
@Service
public class SeckillBucketSnapshotService {

    public static final int STATUS_SELECTED = 0;
    public static final int STATUS_DEDUCTED = 1;
    public static final int STATUS_FAILED = 2;

    @Resource
    private SeckillSnapshotDataSourceManager dataSourceManager;

    @Resource
    private RedisIdWorker redisIdWorker;

    public Snapshot getOrCreate(long candidateOrderId, long userId, long voucherId,
                                int shardNo, int bucketNo) {
        ensureEnabled();
        // 快路径：HTTP重试或同一用户重复请求直接复用已存在的购买占位。
        Snapshot existing = findByUserAndVoucher(userId, voucherId);
        if (existing != null) {
            return existing;
        }

        try {
            // 快照事务与库存事务物理分离。只有这里明确提交成功，调用方才允许进入库存库。
            dataSourceManager.getTransactionTemplate().execute(status -> {
                dataSourceManager.getJdbcTemplate().update(
                        "INSERT INTO tb_seckill_bucket_snapshot " +
                                "(id, order_id, user_id, voucher_id, shard_no, bucket_no, route_version, status) " +
                                "VALUES (?, ?, ?, ?, ?, ?, 0, ?)",
                        redisIdWorker.nextId("bucket_snapshot"),//通过 Redis ID 生成器生成快照表主键
                        candidateOrderId,
                        userId,
                        voucherId,
                        shardNo,
                        bucketNo,
                        STATUS_SELECTED
                );
                return null;
            });
            //插入成功后重新查询
            return requireByOrder(candidateOrderId, userId, voucherId);
        } catch (DataIntegrityViolationException e) {//并发创建冲突处理
            // 两个请求可能同时通过首次查询；uk_user_voucher/uk_order_id 由数据库选出唯一胜者。
            Snapshot winner = findByUserAndVoucher(userId, voucherId);
            //如果当前请求插入失败，很可能是另一个并发请求已经为同一个创建了快照。此时直接返回胜者的快照。
            if (winner != null) {
                return winner;
            }
            //再查询是否是同一个订单
            Snapshot sameOrder = findByOrder(candidateOrderId, userId, voucherId);
            if (sameOrder != null) {
                return sameOrder;
            }
            throw e;
        } catch (RuntimeException e) {//处理普通运行时异常
            // COMMIT 响应丢失时数据库可能已经提交。再次查询，避免把成功提交误判为失败后重选桶。
            Snapshot committed = findByUserAndVoucher(userId, voucherId);
            if (committed != null) {
                return committed;
            }
            throw e;
        }
    }
    /**
     * 根据 userId，和voucherId查询本地数据库的快照表，
     * @param userId
     * @param voucherId
     * @return 查询到的快照表数据对象
     */
    public Snapshot findByUserAndVoucher(long userId, long voucherId) {
        ensureEnabled();
        try {
            return dataSourceManager.getJdbcTemplate().queryForObject(
                    "SELECT order_id, user_id, voucher_id, shard_no, bucket_no, route_version, status, last_error " +
                            "FROM tb_seckill_bucket_snapshot WHERE user_id = ? AND voucher_id = ?",
                    (rs, rowNum) -> map(rs),
                    userId,
                    voucherId
            );
        } catch (EmptyResultDataAccessException e) {
            return null;
        }
    }

    public Snapshot findByOrder(long orderId, long userId, long voucherId) {
        ensureEnabled();
        try {
            return dataSourceManager.getJdbcTemplate().queryForObject(
                    "SELECT order_id, user_id, voucher_id, shard_no, bucket_no, route_version, status, last_error " +
                            "FROM tb_seckill_bucket_snapshot " +
                            "WHERE order_id = ? AND user_id = ? AND voucher_id = ?",
                    (rs, rowNum) -> map(rs),
                    orderId,
                    userId,
                    voucherId
            );
        } catch (EmptyResultDataAccessException e) {
            return null;
        }
    }

    public boolean exists(long orderId, long userId, long voucherId) {
        return findByOrder(orderId, userId, voucherId) != null;
    }

    public void markDeducted(long orderId) {
        updateStatus(orderId, STATUS_DEDUCTED, null);
    }

    /**
     * 将快照收敛到实际成功扣减的路由。并发请求即使持有旧路由，最终也以库存流水对应的桶为准。
     */
    public void markDeducted(long orderId, int shardNo, int bucketNo) {
        ensureEnabled();
        dataSourceManager.getJdbcTemplate().update(
                "UPDATE tb_seckill_bucket_snapshot " +
                        "SET shard_no = ?, bucket_no = ?, status = ?, last_error = NULL, " +
                        "update_time = CURRENT_TIMESTAMP WHERE order_id = ?",
                shardNo,
                bucketNo,
                STATUS_DEDUCTED,
                orderId
        );
    }

    /**
     * 仅允许 SELECTED 快照在同一物理分片内通过 route_version CAS 换桶。
     */
    public boolean rerouteBucket(long orderId, int shardNo, int expectedBucketNo,
                                 long expectedRouteVersion, int newBucketNo) {
        ensureEnabled();
        int rows = dataSourceManager.getJdbcTemplate().update(
                "UPDATE tb_seckill_bucket_snapshot " +
                        "SET bucket_no = ?, route_version = route_version + 1, last_error = NULL, " +
                        "update_time = CURRENT_TIMESTAMP " +
                        "WHERE order_id = ? AND shard_no = ? AND bucket_no = ? " +
                        "AND route_version = ? AND status = ?",
                newBucketNo,
                orderId,
                shardNo,
                expectedBucketNo,
                expectedRouteVersion,
                STATUS_SELECTED
        );
        return rows == 1;
    }

    public void markFailed(long orderId, String error) {
        updateStatus(orderId, STATUS_FAILED, truncate(error));
    }

    private void updateStatus(long orderId, int status, String error) {
        ensureEnabled();
        dataSourceManager.getJdbcTemplate().update(
                "UPDATE tb_seckill_bucket_snapshot " +
                        "SET status = ?, last_error = ?, update_time = CURRENT_TIMESTAMP WHERE order_id = ?",
                status,
                error,
                orderId
        );
    }

    private Snapshot requireByOrder(long orderId, long userId, long voucherId) {
        Snapshot snapshot = findByOrder(orderId, userId, voucherId);
        if (snapshot == null) {
            throw new IllegalStateException("扣减快照提交后未查询到记录，orderId=" + orderId);
        }
        return snapshot;
    }

    private Snapshot map(java.sql.ResultSet rs) throws java.sql.SQLException {
        Snapshot snapshot = new Snapshot();
        snapshot.setOrderId(rs.getLong("order_id"));
        snapshot.setUserId(rs.getLong("user_id"));
        snapshot.setVoucherId(rs.getLong("voucher_id"));
        snapshot.setShardNo(rs.getInt("shard_no"));
        snapshot.setBucketNo(rs.getInt("bucket_no"));
        snapshot.setRouteVersion(rs.getLong("route_version"));
        snapshot.setStatus(rs.getInt("status"));
        snapshot.setLastError(rs.getString("last_error"));
        return snapshot;
    }

    private void ensureEnabled() {
        if (!dataSourceManager.enabled()) {
            throw new IllegalStateException("阶段三独立扣减快照库未初始化");
        }
    }

    private String truncate(String message) {
        if (message == null) {
            return null;
        }
        return message.length() <= 512 ? message : message.substring(0, 512);
    }

    @Data
    public static class Snapshot {
        private Long orderId;
        private Long userId;
        private Long voucherId;
        private Integer shardNo;
        private Integer bucketNo;
        private Long routeVersion;
        private Integer status;
        private String lastError;
    }
}
